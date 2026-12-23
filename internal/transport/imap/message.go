package imap

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sort"
	"time"

	goimap "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/conn"
)

// FetchBatch is how many UIDs one FETCH asks for: a big mailbox is read in pieces, never collected whole.
const FetchBatch = 100

// StoreChunkBytes bounds the serialised events of one Store: the letters of a batch, with their attachments, go to
// the API in portions and the cursor moves after each stored one, so a connection holds at most this much of events
// (plus the letter being read), not a whole batch.
const StoreChunkBytes = 2 * 1024 * 1024

// errStopped is the rate limiter giving up because the context ended.
var errStopped = errors.New("stopped")

// deliverAll walks the UIDs in ascending batches; the cursor moves after each stored batch.
func (s *session) deliverAll(ctx context.Context, uids []goimap.UID, after goimap.UID) error {
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	for start := 0; start < len(uids); start += FetchBatch {
		if ctx.Err() != nil {
			return nil
		}
		end := min(start+FetchBatch, len(uids))
		if err := s.deliver(ctx, goimap.UIDSetNum(uids[start:end]...), after); err != nil {
			return err
		}
	}
	return nil
}

// deliver fetches the messages of the set with UID above after and stores them with the cursor after the last one.
func (s *session) deliver(ctx context.Context, set goimap.UIDSet, after goimap.UID) error {
	options := &goimap.FetchOptions{
		Envelope: true, Flags: true, InternalDate: true, RFC822Size: true, UID: true,
		BodyStructure: &goimap.FetchItemBodyStructure{Extended: true},
	}
	messages, err := s.client.Fetch(set, options).Collect()
	if err != nil {
		return conn.Fail(conn.CodeClosedBySource, "fetch: %s", s.env.Redact(err.Error()))
	}
	sort.Slice(messages, func(i, j int) bool { return messages[i].UID < messages[j].UID })
	previews, err := s.previews(messages)
	if err != nil {
		return err
	}
	state := s.env.State()
	validity, _ := cursorInt(state[UIDValidityKey])
	var events []api.Event
	pending := 0
	for _, m := range messages {
		if m.UID <= after {
			continue
		}
		before := maps.Clone(state)
		msg := messageOf(m, validity, s.spec.Mailbox)
		if preview, ok := previews[m.UID]; ok {
			msg["preview"] = preview
		}
		state[LastUIDKey] = int64(m.UID)
		state[LastDateKey] = m.InternalDate.UTC().Format(time.RFC3339)
		pass, err := s.env.Pass(msg)
		if err != nil && !errors.Is(err, conn.ErrDropped) {
			return err
		}
		if !pass {
			continue
		}
		event := s.env.Event(fmt.Sprintf("%d:%d", validity, m.UID), "email.received", msg)
		if parts := attachmentsOf(m.BodyStructure); len(parts) > 0 {
			if event.Files, err = s.files(m.UID, parts, budget(event, parts)); err != nil {
				return err
			}
			fit(&event)
		}
		n := eventBytes(event)
		if len(events) > 0 && pending+n > StoreChunkBytes {
			if err := s.store(ctx, events, before); err != nil {
				return stopped(err)
			}
			events, pending = nil, 0
		}
		events = append(events, event)
		pending += n
	}
	if len(events) == 0 && state[LastUIDKey] == s.env.State()[LastUIDKey] {
		return nil
	}
	return stopped(s.store(ctx, events, state))
}

// store hands a portion of events to the API with the cursor after its last letter; the cursor moves only once the
// API took them.
func (s *session) store(ctx context.Context, events []api.Event, state map[string]any) error {
	if err := s.env.Limiter.WaitN(ctx, min(len(events), s.env.Limiter.Burst())); err != nil {
		return errStopped
	}
	answer, err := s.env.Sink.Store(ctx, events, s.env.Persisted(state))
	if err != nil {
		return err
	}
	s.env.SetState(state)
	s.env.Status.Stored(answer.Stored + answer.Deferred)
	return nil
}

func stopped(err error) error {
	if errors.Is(err, errStopped) {
		return nil
	}
	return err
}

func messageOf(m *imapclient.FetchMessageBuffer, validity int64, mailbox string) map[string]any {
	msg := map[string]any{
		"uid": int64(m.UID), "uidvalidity": validity, "mailbox": mailbox, "size": m.RFC822Size,
		"internalDate": m.InternalDate.UTC().Format(time.RFC3339), "flags": flags(m.Flags),
	}
	if e := m.Envelope; e != nil {
		msg["messageId"] = e.MessageID
		msg["subject"] = e.Subject
		msg["date"] = e.Date.UTC().Format(time.RFC3339)
		msg["from"] = addresses(e.From)
		msg["to"] = addresses(e.To)
		msg["cc"] = addresses(e.Cc)
		msg["replyTo"] = addresses(e.ReplyTo)
		msg["inReplyTo"] = e.InReplyTo
	}
	return msg
}

func flags(list []goimap.Flag) []any {
	out := make([]any, len(list))
	for i, f := range list {
		out[i] = string(f)
	}
	return out
}

func addresses(list []goimap.Address) []any {
	out := make([]any, 0, len(list))
	for _, a := range list {
		out = append(out, map[string]any{"name": a.Name, "address": a.Addr()})
	}
	return out
}
