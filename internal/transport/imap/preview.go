package imap

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"mime/quotedprintable"
	"slices"
	"strings"
	"unicode/utf8"

	goimap "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"golang.org/x/net/html"
	"golang.org/x/text/encoding/htmlindex"

	"github.com/enyonee/tapline/internal/conn"
)

// textPart is the part of a letter its preview is read from: the first text/plain part that is not a file, else the
// first such text/html part.
type textPart struct {
	path    []int
	html    bool
	enc     string
	charset string
}

func textPartOf(structure goimap.BodyStructure) (textPart, bool) {
	var plain, rich *textPart
	if structure == nil {
		return textPart{}, false
	}
	structure.Walk(func(path []int, part goimap.BodyStructure) bool {
		single, ok := part.(*goimap.BodyStructureSinglePart)
		if !ok {
			return true
		}
		if d := part.Disposition(); d != nil && (strings.EqualFold(d.Value, "attachment") || single.Filename() != "") {
			return false
		}
		found := textPart{path: slices.Clone(path), enc: strings.ToLower(single.Encoding), charset: single.Params["charset"]}
		switch strings.ToLower(single.MediaType()) {
		case "text/plain":
			if plain == nil {
				plain = &found
			}
		case "text/html":
			if rich == nil {
				found.html = true
				rich = &found
			}
		}
		return false
	})
	if plain != nil {
		return *plain, true
	}
	if rich != nil {
		return *rich, true
	}
	return textPart{}, false
}

// section asks for as many bytes of the part as a preview of limit bytes of text can take after decoding.
func (p textPart) section(limit int) *goimap.FetchItemBodySection {
	size := limit
	switch p.enc {
	case "base64":
		size = limit*4/3 + 4
	case "quoted-printable":
		size = limit * 3
	}
	if p.html {
		size *= 4
	}
	return &goimap.FetchItemBodySection{Part: p.path, Peek: true, Partial: &goimap.SectionPartial{Size: int64(size)}}
}

// previews reads the text part of each letter, one FETCH per part path the letters share.
func (s *session) previews(messages []*imapclient.FetchMessageBuffer) (map[goimap.UID]string, error) {
	limit := s.spec.PreviewBytes
	out := map[goimap.UID]string{}
	if limit <= 0 {
		return out, nil
	}
	parts := map[goimap.UID]textPart{}
	groups := map[string][]goimap.UID{}
	for _, m := range messages {
		if part, ok := textPartOf(m.BodyStructure); ok {
			parts[m.UID] = part
			key := fmt.Sprint(part.path, part.enc, part.html)
			groups[key] = append(groups[key], m.UID)
		}
	}
	for _, uids := range groups {
		section := parts[uids[0]].section(limit)
		got, err := s.client.Fetch(goimap.UIDSetNum(uids...), &goimap.FetchOptions{UID: true, BodySection: []*goimap.FetchItemBodySection{section}}).Collect()
		if err != nil {
			return nil, conn.Fail(conn.CodeClosedBySource, "fetch preview: %s", s.env.Redact(err.Error()))
		}
		for _, m := range got {
			if part, ok := parts[m.UID]; ok {
				out[m.UID] = previewText(m.FindBodySection(section), part, limit)
			}
		}
	}
	return out, nil
}

func previewText(raw []byte, part textPart, limit int) string {
	content := decodedPrefix(raw, part.enc)
	if cs := strings.ToLower(part.charset); cs != "" && cs != "utf-8" && cs != "us-ascii" {
		if encoding, err := htmlindex.Get(cs); err == nil {
			if converted, err := encoding.NewDecoder().Bytes(content); err == nil {
				content = converted
			}
		}
	}
	text := strings.ToValidUTF8(string(content), "")
	if part.html {
		text = htmlText(text)
	}
	text = strings.TrimSpace(strings.ReplaceAll(text, "\r\n", "\n"))
	for len(text) > limit {
		_, size := utf8.DecodeLastRuneInString(text)
		text = text[:len(text)-size]
	}
	return text
}

// decodedPrefix decodes a part cut at an arbitrary byte: what decodes before the cut is kept.
func decodedPrefix(raw []byte, enc string) []byte {
	switch enc {
	case "base64":
		clean := bytes.Map(func(r rune) rune {
			if r == '\r' || r == '\n' || r == ' ' || r == '\t' {
				return -1
			}
			return r
		}, raw)
		clean = clean[:len(clean)-len(clean)%4]
		out, _ := io.ReadAll(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(clean)))
		return out
	case "quoted-printable":
		out, _ := io.ReadAll(quotedprintable.NewReader(bytes.NewReader(raw)))
		return out
	}
	return raw
}

var blockTags = map[string]bool{"p": true, "br": true, "div": true, "li": true, "tr": true, "h1": true, "h2": true,
	"h3": true, "h4": true, "h5": true, "h6": true, "table": true, "ul": true, "ol": true, "blockquote": true}

// htmlText is the visible text of an HTML part: blocks become lines, scripts and styles are dropped.
func htmlText(source string) string {
	tokens := html.NewTokenizer(strings.NewReader(source))
	var out strings.Builder
	hidden := 0
	for {
		switch tokens.Next() {
		case html.ErrorToken:
			return linesOf(out.String())
		case html.StartTagToken, html.EndTagToken, html.SelfClosingTagToken:
			token := tokens.Token()
			switch {
			case token.Data == "script" || token.Data == "style" || token.Data == "head":
				if token.Type == html.StartTagToken {
					hidden++
				} else if token.Type == html.EndTagToken && hidden > 0 {
					hidden--
				}
			case blockTags[token.Data]:
				out.WriteByte('\n')
			}
		case html.TextToken:
			if hidden == 0 {
				out.WriteString(tokens.Token().Data)
			}
		}
	}
}

func linesOf(text string) string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if line = strings.Join(strings.Fields(line), " "); line != "" {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}
