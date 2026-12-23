package imap

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/quotedprintable"
	"slices"
	"strings"
	"unicode/utf16"

	goimap "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
)

// Limits of a letter's attachments: past them a file is
// listed by name and size without its content, so one event stays under the API's limit.
const (
	AttachmentMaxBytes  = 512 * 1024
	AttachmentsMaxBytes = 640 * 1024
	// AttachmentsMaxCount is how many files one event lists; the rest are not listed.
	AttachmentsMaxCount = 32
	// eventReserve is kept free of the event's limit for the batch envelope.
	eventReserve = 16 * 1024
)

// Why a file came without its content (`ListenerFileOmitted`).
const (
	OmittedTooLarge      = "too_large"
	OmittedTotalTooLarge = "total_too_large"
	OmittedUnreadable    = "unreadable"
)

// attachment is a part of the letter that isFile tells is a file.
type attachment struct {
	section *goimap.FetchItemBodySection
	file    api.File
	enc     string
}

var names = mime.WordDecoder{}

func attachmentsOf(structure goimap.BodyStructure) []attachment {
	var out []attachment
	if structure == nil {
		return nil
	}
	structure.Walk(func(path []int, part goimap.BodyStructure) bool {
		single, ok := part.(*goimap.BodyStructureSinglePart)
		if !ok {
			return len(out) < AttachmentsMaxCount
		}
		if len(out) == AttachmentsMaxCount {
			return false
		}
		name := single.Filename()
		if decoded, err := names.DecodeHeader(name); err == nil {
			name = decoded
		}
		disposition := part.Disposition()
		if !isFile(single, disposition, name) {
			// A part without a disposition may be a message/rfc822 whose letter carries the files.
			return disposition == nil && len(out) < AttachmentsMaxCount
		}
		if name == "" {
			name = fmt.Sprintf("attachment-%d", len(out)+1)
		}
		enc := strings.ToLower(single.Encoding)
		size := int64(single.Size)
		if enc == "base64" {
			size = size * 3 / 4
		}
		out = append(out, attachment{
			section: &goimap.FetchItemBodySection{Part: slices.Clone(path), Peek: true},
			file:    api.File{Name: shortName(name), ContentType: single.MediaType(), Bytes: size},
			enc:     enc,
		})
		return false
	})
	return out
}

// isFile tells a file from the letter's body: `Content-Disposition: attachment`, `inline` with a file name, or no
// disposition but a `name` in Content-Type on a part that is not the letter's text (forwards and some clients).
func isFile(single *goimap.BodyStructureSinglePart, disposition *goimap.BodyStructureDisposition, name string) bool {
	if disposition == nil {
		media := strings.ToLower(single.MediaType())
		return name != "" && media != "text/plain" && media != "text/html"
	}
	kind := strings.ToLower(disposition.Value)
	return kind == "attachment" || (kind == "inline" && name != "")
}

// FileNameMaxUnits bounds a file name in UTF-16 units, as receivers commonly use it in a file path; the extension
// stays, so the path tells what the file is.
const FileNameMaxUnits = 100

// fileExtMaxUnits is the longest tail after the last dot still kept as the extension.
const fileExtMaxUnits = 16

func shortName(name string) string {
	if units(name) <= FileNameMaxUnits {
		return name
	}
	ext := ""
	if dot := strings.LastIndex(name, "."); dot > 0 && units(name[dot:]) <= fileExtMaxUnits {
		ext = name[dot:]
		name = name[:dot]
	}
	room := FileNameMaxUnits - units(ext)
	var stem strings.Builder
	for _, r := range name {
		n := utf16.RuneLen(r)
		if n < 0 {
			n = 1
		}
		if room < n {
			break
		}
		room -= n
		stem.WriteRune(r)
	}
	return stem.String() + ext
}

func units(text string) int {
	n := 0
	for _, r := range text {
		if l := utf16.RuneLen(r); l > 0 {
			n += l
		} else {
			n++
		}
	}
	return n
}

// budget is how many bytes of content the event can still carry: the letter's limit, and what base64 leaves of
// the API's limit of one event with the files' metadata.
func budget(event api.Event, parts []attachment) int64 {
	listed := event
	listed.Files = make([]api.File, len(parts))
	for i, p := range parts {
		listed.Files[i] = p.file
	}
	raw, _ := json.Marshal(listed)
	left := int64(api.EventMaxBytes-eventReserve-len(raw)) * 3 / 4
	return max(0, min(AttachmentsMaxBytes, left))
}

// files fetches the contents that fit the limits in one FETCH; the rest are listed with the reason.
func (s *session) files(uid goimap.UID, parts []attachment, room int64) ([]api.File, error) {
	var wanted []*goimap.FetchItemBodySection
	for i := range parts {
		p := &parts[i]
		switch {
		case p.file.Bytes > AttachmentMaxBytes:
			p.file.Omitted = OmittedTooLarge
		case p.file.Bytes > room:
			p.file.Omitted = OmittedTotalTooLarge
		default:
			room -= p.file.Bytes
			wanted = append(wanted, p.section)
		}
	}
	var got *imapclient.FetchMessageBuffer
	if len(wanted) > 0 {
		messages, err := s.client.Fetch(goimap.UIDSetNum(uid), &goimap.FetchOptions{UID: true, BodySection: wanted}).Collect()
		if err != nil {
			return nil, conn.Fail(conn.CodeClosedBySource, "fetch attachments: %s", s.env.Redact(err.Error()))
		}
		if len(messages) > 0 {
			got = messages[0]
		}
	}
	out := make([]api.File, 0, len(parts))
	for _, p := range parts {
		if p.file.Omitted == "" {
			p.file = contentOf(p, got)
		}
		out = append(out, p.file)
	}
	return out, nil
}

func contentOf(p attachment, got *imapclient.FetchMessageBuffer) api.File {
	file := p.file
	var raw []byte
	if got != nil {
		raw = got.FindBodySection(p.section)
	}
	content, err := decoded(raw, p.enc)
	if raw == nil || err != nil {
		file.Omitted = OmittedUnreadable
		return file
	}
	file.Bytes = int64(len(content))
	if file.Bytes > AttachmentMaxBytes {
		file.Omitted = OmittedTooLarge
		return file
	}
	file.Content = base64.StdEncoding.EncodeToString(content)
	return file
}

// fit keeps the letter when its event comes out over the API's limit (long metadata, escaping): the largest
// contents are taken off, the files listed as total_too_large, instead of the whole event being dropped.
func fit(event *api.Event) {
	for eventBytes(*event) > api.EventMaxBytes-eventReserve {
		largest := -1
		for i, f := range event.Files {
			if f.Content != "" && (largest < 0 || len(f.Content) > len(event.Files[largest].Content)) {
				largest = i
			}
		}
		if largest < 0 {
			return
		}
		event.Files[largest].Content = ""
		event.Files[largest].Omitted = OmittedTotalTooLarge
	}
}

func eventBytes(event api.Event) int {
	raw, _ := json.Marshal(event)
	return len(raw)
}

func decoded(raw []byte, enc string) ([]byte, error) {
	switch enc {
	case "base64":
		return io.ReadAll(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(raw)))
	case "quoted-printable":
		return io.ReadAll(quotedprintable.NewReader(bytes.NewReader(raw)))
	}
	return raw, nil
}
