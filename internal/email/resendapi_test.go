package email

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/mail"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"

	"github.com/useopendesk/opendesk/internal/crypto"
	"github.com/useopendesk/opendesk/internal/domain"
)

type resendCall struct {
	auth, idem string
	body       resendEmail
}

// fakeResend answers as Resend does: a repeated idempotency key gets the email it already
// took, and one with another message 409. answer, when set, replaces the next answer; took
// says whether Resend took the message all the same.
type fakeResend struct {
	*httptest.Server
	mu     sync.Mutex
	calls  []resendCall
	taken  map[string]string // idempotency key: the message
	ids    map[string]string // idempotency key: the id Resend gave the email
	answer func(rw http.ResponseWriter) (took bool)
	// msgIDs is the Message-ID of each email by its id, for GET /emails/{id}; gets counts
	// those requests, and getAnswer, when set, answers them instead.
	msgIDs    map[string]string
	gets      []resendCall
	getAnswer func(rw http.ResponseWriter)
}

// sesID sets the Message-ID Resend reports for email id.
func (f *fakeResend) sesID(id, msgID string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgIDs[id] = msgID
}

// onGet sets how lookups are answered.
func (f *fakeResend) onGet(answer func(http.ResponseWriter)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getAnswer = answer
}

// next sets how the next request is answered.
func (f *fakeResend) next(answer func(http.ResponseWriter) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.answer = answer
}

// got returns the requests so far and how many emails Resend took.
func (f *fakeResend) got() ([]resendCall, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls), len(f.taken)
}

func newFakeResend(t *testing.T) *fakeResend {
	t.Helper()
	f := &fakeResend{taken: map[string]string{}, ids: map[string]string{}, msgIDs: map[string]string{}}
	f.Server = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if id, ok := strings.CutPrefix(r.URL.Path, "/emails/"); ok && r.Method == http.MethodGet {
			f.gets = append(f.gets, resendCall{auth: r.Header.Get("Authorization")})
			if f.getAnswer != nil {
				f.getAnswer(rw)
				return
			}
			msgID, known := f.msgIDs[id]
			if !known {
				rw.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(rw).Encode(map[string]any{"object": "email", "id": id, "message_id": msgID})
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/emails" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		raw, _ := io.ReadAll(r.Body)
		c := resendCall{auth: r.Header.Get("Authorization"), idem: r.Header.Get("Idempotency-Key")}
		if err := json.Unmarshal(raw, &c.body); err != nil {
			t.Errorf("body: %v", err)
		}
		f.calls = append(f.calls, c)
		if f.answer != nil {
			answer := f.answer
			f.answer = nil
			if answer(rw) {
				f.taken[c.idem] = string(raw)
			}
			return
		}
		if had, ok := f.taken[c.idem]; ok && had != string(raw) {
			resendSays(409, "invalid_idempotent_request")(rw)
			return
		}
		f.taken[c.idem] = string(raw)
		if f.ids[c.idem] == "" {
			f.ids[c.idem] = "re_" + strconv.Itoa(len(f.ids)+1)
		}
		_, _ = rw.Write([]byte(`{"id":"` + f.ids[c.idem] + `"}`))
	}))
	t.Cleanup(f.Close)
	return f
}

// resendSays is an answer with a status and an error name, for a message not taken.
func resendSays(status int, name string) func(http.ResponseWriter) bool {
	return func(rw http.ResponseWriter) bool {
		rw.WriteHeader(status)
		_, _ = rw.Write([]byte(`{"statusCode":` + strconv.Itoa(status) + `,"name":"` + name + `","message":"nope"}`))
		return false
	}
}

// lostAnswer drops the connection after Resend took the message.
func lostAnswer(rw http.ResponseWriter) bool {
	c, _, err := rw.(http.Hijacker).Hijack()
	if err == nil {
		_ = c.Close()
	}
	return true
}

// resendMailbox is a forwarding mailbox set up with Resend's SMTP server.
func resendMailbox(w *world, base string) *mailboxRow {
	w.s.resendAPI, w.s.resendBase = true, base
	return w.mailbox(InboundForwarding, OutboundSMTP, func(m *mailboxRow, c *credentials) {
		m.Config = MailboxConfig{SMTPHost: "smtp.resend.com", SMTPPort: 2465, SMTPTLS: TLSImplicit, SMTPUsername: "resend"}
		c.SMTPPassword = "re_test_key"
	})
}

// A reply from a Resend mailbox goes through Resend's API with both threading headers.
func TestResendAPIReplyKeepsThreadingHeaders(t *testing.T) {
	w := newWorld(t)
	srv := newFakeResend(t)
	m := resendMailbox(w, srv.URL)
	from := customer()
	in := w.receive(m, fixture(t, "new_plain.eml", "{{FROM}}", from, "{{TO}}", w.forwardAddr(m, ""), "{{ID}}", "abc"+crypto.RandomString(6)))
	inMsg := w.messageFor(in)
	mid := w.agentReply(inMsg.TicketID, "Unplug it now & call us.", "")
	if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err != nil {
		t.Fatal(err)
	}
	calls, _ := srv.got()
	if len(calls) != 1 {
		t.Fatalf("Resend got %d calls", len(calls))
	}
	c := calls[0]
	want := *inMsg.MsgID
	if c.body.Headers["In-Reply-To"] != want || !strings.Contains(c.body.Headers["References"], want) {
		t.Fatalf("threading headers %v, want %s", c.body.Headers, want)
	}
	if c.auth != "Bearer re_test_key" || c.idem == "" || len(c.body.To) != 1 || c.body.To[0] != from {
		t.Fatalf("auth %q idem %q to %v", c.auth, c.idem, c.body.To)
	}
	if !strings.Contains(c.body.From, m.Email) || !strings.Contains(c.body.HTML, "Unplug it now") || c.body.Headers[loopHeader] == "" {
		t.Fatalf("from %q headers %v", c.body.From, c.body.Headers)
	}
	if got := w.message(mid); got.Delivery != "sent" {
		t.Fatalf("delivery %v", got.Delivery)
	}
}

// resendReply is an agent's reply waiting to go out through a fake Resend.
func resendReply(t *testing.T) (w *world, srv *fakeResend, m *mailboxRow, mid uuid.UUID) {
	t.Helper()
	w, srv = newWorld(t), newFakeResend(t)
	m = resendMailbox(w, srv.URL)
	in := w.receive(m, fixture(t, "new_plain.eml", "{{FROM}}", customer(), "{{TO}}", w.forwardAddr(m, ""), "{{ID}}", "abc"+crypto.RandomString(6)))
	return w, srv, m, w.agentReply(w.messageFor(in).TicketID, "Hi", "")
}

// wantUnconfirmed checks a reply Resend may have is not called failed: its author is told once
// that it is not confirmed, and the ticket is not opened again.
func wantUnconfirmed(t *testing.T, w *world, mid uuid.UUID) {
	t.Helper()
	got := w.message(mid)
	if got.Delivery != "sent" || got.DelivError != domain.Unconfirmed {
		t.Fatalf("delivery %q %q", got.Delivery, got.DelivError)
	}
	if w.count(`SELECT count(*) FROM messages WHERE id = $1 AND delivery_meta = '{"unconfirmed": true}'`, mid) != 1 {
		t.Fatal("not marked unconfirmed")
	}
	notes := w.undeliveredNotes()
	if len(notes) != 1 || notes[0].User != w.uid || notes[0].Data["unconfirmed"] != true ||
		notes[0].Data["message_id"] != mid.String() || notes[0].Data["reason"] != domain.Unconfirmed {
		t.Fatalf("notes %+v", notes)
	}
	if got := w.ticket(notes[0].Ticket).Status; got != domain.StatusPending || w.reopenedUndelivered(notes[0].Ticket) != 0 {
		t.Fatalf("ticket %s, want it left pending", got)
	}
}

func snoozed(err error) bool {
	var sn *river.JobSnoozeError
	return errors.As(err, &sn)
}

// Resend refusing the message fails the send for good; a busy Resend is retried, and fails it
// once the attempts are used, since it took nothing.
func TestResendAPIFailures(t *testing.T) {
	w, srv, _, mid := resendReply(t)
	srv.next(resendSays(422, "validation_error"))
	_ = w.s.sendMessage(w.ctx, w.wid, mid, false)
	if got := w.message(mid); got.Delivery != "failed" || !strings.Contains(got.DelivError, "nope") {
		t.Fatalf("422: delivery %q %q", got.Delivery, got.DelivError)
	}

	w, srv, _, mid = resendReply(t)
	srv.next(resendSays(429, "rate_limit_exceeded"))
	if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err == nil || snoozed(err) || w.message(mid).Delivery != "pending" {
		t.Fatalf("429: want a retry, got %v", err)
	}
	srv.next(resendSays(429, "daily_quota_exceeded"))
	if err := w.s.sendMessage(w.ctx, w.wid, mid, true); err != nil || w.message(mid).Delivery != "failed" {
		t.Fatalf("429 on the last attempt: %v, %q", err, w.message(mid).Delivery)
	}
	if n := w.count(`SELECT count(*) FROM messages WHERE id = $1 AND delivery_meta = '{}'`, mid); n != 1 {
		t.Fatal("a refused message keeps the note of a try")
	}

	// Nothing listens: nothing was handed over.
	w, srv, _, mid = resendReply(t)
	srv.Close()
	if err := w.s.sendMessage(w.ctx, w.wid, mid, true); err != nil || w.message(mid).Delivery != "failed" {
		t.Fatalf("unreachable on the last attempt: %v, %q", err, w.message(mid).Delivery)
	}
}

// A lost answer is asked for again with the same key: the message goes out once.
func TestResendLostAnswerSendsOnce(t *testing.T) {
	w, srv, _, mid := resendReply(t)
	srv.next(lostAnswer)
	if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err == nil || w.message(mid).Delivery != "pending" {
		t.Fatalf("want a retry, got %v, %q", err, w.message(mid).Delivery)
	}
	// Also when the attempts are used up and Resend is still at it.
	for _, answer := range []func(http.ResponseWriter) bool{lostAnswer, resendSays(409, "concurrent_idempotent_requests"),
		resendSays(500, "application_error"), resendSays(503, "service_unavailable"), resendSays(429, "rate_limit_exceeded")} {
		srv.next(answer)
		if err := w.s.sendMessage(w.ctx, w.wid, mid, true); !snoozed(err) || w.message(mid).Delivery != "pending" {
			t.Fatalf("want to wait, got %v, %q", err, w.message(mid).Delivery)
		}
	}
	if err := w.s.sendMessage(w.ctx, w.wid, mid, true); err != nil {
		t.Fatal(err)
	}
	if got := w.message(mid); got.Delivery != "sent" || got.DelivError != "" {
		t.Fatalf("delivery %q %q", got.Delivery, got.DelivError)
	}
	if n := w.count(`SELECT count(*) FROM messages WHERE id = $1 AND delivery_meta = '{"resend_id": "re_1"}'`, mid); n != 1 {
		t.Fatal("a confirmed message keeps the note of a try, or not the id Resend gave it")
	}
	if _, taken := srv.got(); taken != 1 {
		t.Fatalf("Resend took %d emails", taken)
	}
}

// A retry whose message changed meanwhile (the customer wrote again) is refused by Resend,
// which has the first one: the reply is not called failed.
func TestResendChangedRetryIsNotFailed(t *testing.T) {
	w, srv, m, mid := resendReply(t)
	srv.next(lostAnswer)
	if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err == nil {
		t.Fatal("want a retry")
	}
	mustExec(t, w.d, `UPDATE mailboxes SET display_name = 'Renamed', name = 'Renamed' WHERE id = $1`, m.ID)
	mustExec(t, w.d, `UPDATE messages SET body_html = '<p>Hi again</p>' WHERE id = $1`, mid)
	mustExec(t, w.d, `UPDATE tickets SET status = 'pending' WHERE workspace_id = $1`, w.wid)
	_ = w.s.sendMessage(w.ctx, w.wid, mid, false)
	wantUnconfirmed(t, w, mid)
	if calls, taken := srv.got(); len(calls) != 2 || taken != 1 {
		t.Fatalf("%d calls, %d emails", len(calls), taken)
	}
}

// Once Resend may have a reply, nothing that goes wrong later calls it failed or hands it
// over a way that could send it twice.
func TestResendUnconfirmed(t *testing.T) {
	for name, later := range map[string]struct {
		change func(w *world, srv *fakeResend, m *mailboxRow, mid uuid.UUID)
		calls  int
	}{
		"the key was revoked": {func(_ *world, srv *fakeResend, _ *mailboxRow, _ uuid.UUID) {
			srv.next(resendSays(401, "restricted_api_key"))
		}, 2},
		"Resend forgets the key": {func(w *world, _ *fakeResend, _ *mailboxRow, mid uuid.UUID) {
			mustExec(t, w.d, `UPDATE messages SET delivery_meta = jsonb_build_object('resend', jsonb_build_object('tried_at', now() - interval '23 hours 1 minute')) WHERE id = $1`, mid)
		}, 1},
		"the mailbox sends another way": {func(w *world, _ *fakeResend, _ *mailboxRow, _ uuid.UUID) { w.s.resendAPI = false }, 1},
		"the mailbox is disabled": {func(w *world, _ *fakeResend, m *mailboxRow, _ uuid.UUID) {
			mustExec(t, w.d, `UPDATE mailboxes SET status = 'disabled' WHERE id = $1`, m.ID)
		}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			w, srv, m, mid := resendReply(t)
			srv.next(lostAnswer)
			if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err == nil {
				t.Fatal("want a retry")
			}
			mustExec(t, w.d, `UPDATE tickets SET status = 'pending' WHERE workspace_id = $1`, w.wid)
			later.change(w, srv, m, mid)
			_ = w.s.sendMessage(w.ctx, w.wid, mid, false)
			wantUnconfirmed(t, w, mid)
			if calls, _ := srv.got(); len(calls) != later.calls {
				t.Fatalf("%d calls, want %d", len(calls), later.calls)
			}
		})
	}
}

// The message and the key go to Resend's address only.
func TestResendRedirectIsNotFollowed(t *testing.T) {
	for _, status := range []int{301, 302, 307, 308} {
		w, srv, _, mid := resendReply(t)
		elsewhere := 0
		other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere++ }))
		t.Cleanup(other.Close)
		srv.next(func(rw http.ResponseWriter) bool {
			rw.Header().Set("Location", other.URL+"/emails")
			rw.WriteHeader(status)
			return false
		})
		if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err == nil || elsewhere != 0 || w.message(mid).Delivery != "pending" {
			t.Fatalf("%d: err %v, %d requests elsewhere, delivery %q", status, err, elsewhere, w.message(mid).Delivery)
		}
	}
}

// An auto-reply keeps its key across the attempts of its job, and is not handed over again
// once Resend may have forgotten it.
func TestResendTicketEmailSendsOnce(t *testing.T) {
	w, srv, _, mid := resendReply(t)
	args := jobsSendTicketEmail(w.wid, w.message(mid).TicketID, "Got it", "<p>Got it</p>")
	srv.next(lostAnswer)
	if err := w.s.sendTicketEmail(w.ctx, args, onceForJob(args, 7, time.Time{})); err == nil {
		t.Fatal("want a retry")
	}
	if err := w.s.sendTicketEmail(w.ctx, args, onceForJob(args, 7, time.Now().Add(-time.Minute))); err != nil {
		t.Fatal(err)
	}
	calls, taken := srv.got()
	if len(calls) != 2 || taken != 1 || calls[0].idem == "" {
		t.Fatalf("%d calls, %d emails", len(calls), taken)
	}
	if err := w.s.sendTicketEmail(w.ctx, args, onceForJob(args, 7, time.Now().Add(-24*time.Hour))); !isPermanent(err) {
		t.Fatalf("a day later: %v", err)
	}
	if calls, _ = srv.got(); len(calls) != 2 {
		t.Fatalf("a day later: %d calls", len(calls))
	}
	if err := w.s.sendTicketEmail(w.ctx, args, onceForJob(args, 8, time.Time{})); err != nil {
		t.Fatal(err)
	}
	if _, taken = srv.got(); taken != 2 {
		t.Fatalf("another email: %d emails", taken)
	}
}

// Names go into the JSON as they are written, in every address field.
func TestResendAddresses(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"", "a@acme.test"},
		{"Acme Support", "Acme Support <a@acme.test>"},
		{"Zoë Müller-Łukasz", "Zoë Müller-Łukasz <a@acme.test>"},
		{"Ügyfélszolgálat 株式会社", "Ügyfélszolgálat 株式会社 <a@acme.test>"},
		{"Núñez, José", `"Núñez, José" <a@acme.test>`},
		{`Åsa "Ace" <x@y.test>`, `"Åsa \"Ace\" <x@y.test>" <a@acme.test>`},
		{"Zoë\r\nBcc: x@y.test", `"ZoëBcc: x@y.test" <a@acme.test>`},
	} {
		got := resendAddress(mail.Address{Name: tc.name, Address: "a@acme.test"})
		if got != tc.want {
			t.Errorf("%q: %s, want %s", tc.name, got, tc.want)
		}
		if back, err := mail.ParseAddress(got); err != nil || back.Address != "a@acme.test" {
			t.Errorf("%q reads back as %v, %v", tc.name, back, err)
		}
	}
	raw, err := json.Marshal(resendPayload(&outMessage{
		From: mail.Address{Name: "Zoë via Café", Address: "help@acme.test"}, ReplyTo: &mail.Address{Name: "Équipe Café", Address: "réponse@café.test"},
		To: []string{"jürgen@müller.test"}, Cc: []string{"søren@ørsted.test"}, Bcc: []string{"łukasz@żółw.test"},
		Subject: "Ré: déjà vu", Attachments: []outAttachment{{Filename: "résumé.pdf", ContentType: "application/pdf", Data: []byte("x")}}}))
	if err != nil {
		t.Fatal(err)
	}
	var p resendEmail
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	if p.From != "Zoë via Café <help@acme.test>" || p.ReplyTo[0] != "Équipe Café <réponse@café.test>" || p.To[0] != "jürgen@müller.test" ||
		p.Cc[0] != "søren@ørsted.test" || p.Bcc[0] != "łukasz@żółw.test" || p.Subject != "Ré: déjà vu" || p.Attachments[0].Filename != "résumé.pdf" {
		t.Fatalf("payload %s", raw)
	}
	if bytes.Contains(raw, []byte("=?")) {
		t.Fatalf("a mail header encoding in the JSON: %s", raw)
	}
}

// A reply from an agent with an accented name says so to Resend.
func TestResendReplyNamesTheAgent(t *testing.T) {
	w, srv, m, mid := resendReply(t)
	mustExec(t, w.d, `UPDATE users SET name = 'Zoë Müller' WHERE id = $1`, w.uid)
	mustExec(t, w.d, `UPDATE mailboxes SET from_name_format = '{agent_first} – Café' WHERE id = $1`, m.ID)
	if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err != nil {
		t.Fatal(err)
	}
	calls, _ := srv.got()
	if got := calls[0].body.From; !strings.HasPrefix(got, "Zoë") || strings.Contains(got, "=?") {
		t.Fatalf("from %q", got)
	}
}

// Off, which is the default, or for another server, a mailbox sends over SMTP.
func TestResendAPIIsOptional(t *testing.T) {
	w := newWorld(t)
	m := resendMailbox(w, "http://127.0.0.1:1")
	if !w.s.usesResendAPI(m) || w.s.recordsMessageID(m, true) {
		t.Fatal("on: Resend's API sends, with a Message-ID of its own")
	}
	m.Config.SMTPHost = "smtp.example.com"
	if w.s.usesResendAPI(m) {
		t.Fatal("another server")
	}
	m.Config.SMTPHost = "smtp.resend.com"
	if s := newService(w.d); s.usesResendAPI(m) {
		t.Fatal("on without MAILBOX_RESEND_API")
	}
}
