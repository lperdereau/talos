// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package domain

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/digitalocean/go-libvirt"
	"libvirt.org/go/libvirtxml"
)

type destinationPlan struct {
	params []libvirt.TypedParam
	flags  libvirt.DomainMigrateFlags
}

// planDestination works out what a migration to a destination which renders another definition asks of libvirt:
// the definition the guest arrives with and the disks to copy, or nothing when every path stays.
func (c *client) planDestination(found libvirt.Domain, d Domain, opts MigrateOptions) (destinationPlan, error) {
	if opts.DestinationXML == "" {
		return destinationPlan{}, nil
	}

	liveXML, err := c.rpc.DomainGetXMLDesc(found, libvirt.DomainXMLMigratable)
	if err != nil {
		return destinationPlan{}, fmt.Errorf("error reading the definition of domain %q: %w", d.Name, err)
	}

	paths, copied, err := compareDisks(liveXML, opts.DestinationXML, opts.CopyPaths)
	if err != nil {
		return destinationPlan{}, fmt.Errorf("error comparing the disks of domain %q with the destination: %w", d.Name, err)
	}

	if len(paths) == 0 && len(copied) == 0 {
		return destinationPlan{}, nil
	}

	_, digests, err := domainDefinition(d, opts.DestinationXML)
	if err != nil {
		return destinationPlan{}, err
	}

	destinationXML, err := destinationDefinition(liveXML, paths, digests)
	if err != nil {
		return destinationPlan{}, fmt.Errorf("error editing the definition of domain %q for the destination: %w", d.Name, err)
	}

	plan := destinationPlan{
		params: []libvirt.TypedParam{{Field: libvirt.MigrateParamDestXML, Value: *libvirt.NewTypedParamValueString(destinationXML)}},
	}

	if len(copied) == 0 {
		return plan, nil
	}

	if opts.DisksURI == "" {
		return destinationPlan{}, fmt.Errorf("domain %q has disks to copy, and no socket to copy them to", d.Name)
	}

	plan.flags = libvirt.MigrateNonSharedDisk
	plan.params = append(plan.params, copyParameters(copied, opts.DisksURI)...)

	return plan, nil
}

// copyParameters names the socket the disks are copied to, and the disks: without the list, libvirt copies every writable
// disk which is not shared, the ones which stay included.
func copyParameters(copied []string, disksURI string) []libvirt.TypedParam {
	params := make([]libvirt.TypedParam, 0, 1+len(copied))
	params = append(params, libvirt.TypedParam{Field: libvirt.MigrateParamDisksURI, Value: *libvirt.NewTypedParamValueString(disksURI)})

	for _, target := range copied {
		params = append(params, libvirt.TypedParam{Field: libvirt.MigrateParamMigrateDisks, Value: *libvirt.NewTypedParamValueString(target)})
	}

	return params
}

type diskFile struct {
	path     string
	copyable bool
}

// diskFiles lists the disks and CD-ROMs a definition holds in files, by guest target.
func diskFiles(definition string) (map[string]diskFile, error) {
	var desc libvirtxml.Domain

	if err := desc.Unmarshal(definition); err != nil {
		return nil, fmt.Errorf("invalid domain XML: %w", err)
	}

	files := map[string]diskFile{}

	if desc.Devices == nil {
		return files, nil
	}

	for _, disk := range desc.Devices.Disks {
		if disk.Target == nil || disk.Source == nil || disk.Source.File == nil {
			continue
		}

		files[disk.Target.Dev] = diskFile{
			path:     disk.Source.File.File,
			copyable: (disk.Device == "" || disk.Device == "disk") && disk.ReadOnly == nil,
		}
	}

	return files, nil
}

// compareDisks returns the paths which change from the domain to its destination definition, and the guest targets
// of the disks to copy: the writable ones with another path there, and the ones named in copyPaths.
func compareDisks(liveXML, destinationXML string, copyPaths []string) (map[string]string, []string, error) {
	live, err := diskFiles(liveXML)
	if err != nil {
		return nil, nil, err
	}

	destination, err := diskFiles(destinationXML)
	if err != nil {
		return nil, nil, err
	}

	paths := map[string]string{}

	var copied []string

	for _, target := range slices.Sorted(maps.Keys(live)) {
		from, to := live[target], destination[target]

		if to.path == "" {
			continue
		}

		if err = recordPath(paths, from.path, to.path); err != nil {
			return nil, nil, err
		}

		if from.copyable && (from.path != to.path || slices.Contains(copyPaths, from.path)) {
			copied = append(copied, target)
		}
	}

	return paths, copied, checkCopyPaths(copyPaths, live, copied)
}

// checkCopyPaths refuses a path to copy which no disk to copy has.
func checkCopyPaths(copyPaths []string, live map[string]diskFile, copied []string) error {
	for _, path := range copyPaths {
		if !slices.ContainsFunc(copied, func(target string) bool { return live[target].path == path }) {
			return fmt.Errorf("no writable disk is at %s, which is to be copied", path)
		}
	}

	return nil
}

func recordPath(paths map[string]string, from, to string) error {
	if known, ok := paths[from]; ok && known != to {
		return fmt.Errorf("the path %s becomes both %s and %s", from, known, to)
	}

	if from != to {
		paths[from] = to
	}

	return nil
}

// destinationDefinition edits the definition of the domain as text: a parse and a marshal could drop elements libvirt knows.
func destinationDefinition(liveXML string, paths map[string]string, digests definitionDigests) (string, error) {
	edited, err := replacePaths(liveXML, paths)
	if err != nil {
		return "", err
	}

	return replaceDigests(edited, digests)
}

type edit struct {
	start, end  int
	replacement string
}

func applyEdits(text string, edits []edit) string {
	slices.SortFunc(edits, func(a, b edit) int { return b.start - a.start })

	for _, e := range edits {
		text = text[:e.start] + e.replacement + text[e.end:]
	}

	return text
}

func replacePaths(definition string, paths map[string]string) (string, error) {
	var edits []edit

	for _, from := range slices.Sorted(maps.Keys(paths)) {
		escaped := regexp.QuoteMeta(escapeXML(from))
		pattern := regexp.MustCompile(`(<source\b[^>]*\bfile=)(?:'` + escaped + `'|"` + escaped + `")`)

		matches := pattern.FindAllStringSubmatchIndex(definition, -1)
		if len(matches) != 1 {
			return "", fmt.Errorf("the path %s is in the definition %d times, expected once", from, len(matches))
		}

		edits = append(edits, edit{start: matches[0][3], end: matches[0][1], replacement: "'" + escapeXML(paths[from]) + "'"})
	}

	return applyEdits(definition, edits), nil
}

var xmlEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", "'", "&apos;", `"`, "&quot;")

func escapeXML(text string) string {
	return xmlEscaper.Replace(text)
}

var (
	definitionElement      = regexp.MustCompile(`<(\w+):definition\b([^>]*)>[^<]*</(\w+):definition>`)
	configurationAttribute = regexp.MustCompile(`\bconfiguration=(?:"[^"]*"|'[^']*')`)
)

func replaceDigests(definition string, digests definitionDigests) (string, error) {
	var edits []edit

	for _, match := range definitionElement.FindAllStringSubmatchIndex(definition, -1) {
		prefix, attributes := definition[match[2]:match[3]], definition[match[4]:match[5]]

		if prefix != definition[match[6]:match[7]] || !strings.Contains(attributes, `"`+metadataNamespace+`"`) && !strings.Contains(attributes, `'`+metadataNamespace+`'`) {
			continue
		}

		configuration := `configuration="` + digests.Configuration + `"`
		if configurationAttribute.MatchString(attributes) {
			attributes = configurationAttribute.ReplaceAllLiteralString(attributes, configuration)
		} else {
			attributes += " " + configuration
		}

		edits = append(edits, edit{
			start:       match[0],
			end:         match[1],
			replacement: fmt.Sprintf("<%s:definition%s>%s</%s:definition>", prefix, attributes, digests.Full, prefix),
		})
	}

	if len(edits) != 1 {
		return "", fmt.Errorf("the Talos definition metadata is in the definition %d times, expected once", len(edits))
	}

	return applyEdits(definition, edits), nil
}
