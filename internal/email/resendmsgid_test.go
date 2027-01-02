package email

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/useopendesk/opendesk/internal/crypto"
	"github.com/useopendesk/opendesk/internal/jobs"
)

// resendLookup is the Message-ID lookup queued for reply mid.
func resendLookup(t *testing.T, w *world, mid uuid.UUID) jobs.ResendMessageIDArgs {
	t.Helper()
	var raw []byte
	if err := w.d.DB.Pool.QueryRow(w.ctx, `SELECT args FROM river_job WHERE kind = $1 AND args->>'message_id' = $2`,
		jobs.ResendMessageIDArgs{}.Kind(), mid.String()).Scan(&raw); err != nil {
		t.Fatalf("no lookup queued: %v", err)
	}
	var a jobs.ResendMessageIDArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatal(err)
	}
	return a
}

func lookupJob(a jobs.ResendMessageIDArgs, attempt int) *river.Job[jobs.ResendMessageIDArgs] {
	return &river.Job[jobs.ResendMessageIDArgs]{JobRow: &rivertype.JobRow{Attempt: attempt, MaxAttempts: resendLookupAttempts}, Args: a}
}

// A reply Resend took keeps Resend's id, and once Resend reports the Message-ID the email
// went out with, an answer that names only that id in In-Reply-To joins the ticket.
func TestResendMessageIDThreadsTheAnswer(t *testing.T) {
	w, srv, m, mid := resendReply(t)
	ticketID := w.message(mid).TicketID
	if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err != nil {
		t.Fatal(err)
	}
	if n := w.count(`SELECT count(*) FROM messages WHERE id = $1 AND provider_message_id = 're_1' AND delivery_meta->>'resend_id' = 're_1'`, mid); n != 1 {
		t.Fatal("the Resend id is not on the message")
	}
	ours := *w.message(mid).MsgID
	a := resendLookup(t, w, mid)
	if a.ResendID != "re_1" || a.MailboxID != m.ID || a.WorkspaceID != w.wid {
		t.Fatalf("lookup %+v", a)
	}

	ses := "<010001a2ca6ba937-" + crypto.RandomString(8) + "-000000@email.amazonses.com>"
	srv.sesID("re_1", ses)
	if err := (&resendMessageIDWorker{s: w.s}).Work(w.ctx, lookupJob(a, 1)); err != nil {
		t.Fatal(err)
	}
	if got := *w.message(mid).MsgID; got != ses {
		t.Fatalf("Message-ID %s, want Resend's %s (was %s)", got, ses, ours)
	}
	srv.mu.Lock()
	gets := srv.gets
	srv.mu.Unlock()
	if len(gets) != 1 || gets[0].auth != "Bearer re_test_key" {
		t.Fatalf("lookups %+v", gets)
	}

	// Each reply keeps its own Resend id.
	next := w.agentReply(ticketID, "One more thing.", "")
	if err := w.s.sendMessage(w.ctx, w.wid, next, false); err != nil {
		t.Fatal(err)
	}
	if n := w.count(`SELECT count(*) FROM messages WHERE id = $1 AND provider_message_id = 're_2'`, next); n != 1 {
		t.Fatal("the next reply does not keep its own Resend id")
	}

	// The customer's answer names our reply only in In-Reply-To, with no ticket number.
	raw := "From: Carla <" + customer() + ">\nTo: " + w.forwardAddr(m, "") + "\nSubject: Re: Printer is on fire\n" +
		"Date: Fri, 01 Jan 2027 12:00:00 +0000\nMessage-ID: <answer-" + crypto.RandomString(8) + "@customer.test>\n" +
		"In-Reply-To: " + ses + "\nContent-Type: text/plain; charset=utf-8\n\nThanks, that worked.\n"
	answer := w.messageFor(w.receive(m, raw))
	if answer.TicketID != ticketID {
		t.Fatalf("the answer opened ticket %s, want %s", answer.TicketID, ticketID)
	}
}

// The lookup tries again while Resend has no Message-ID yet, and stops for good when the key
// may not read emails or the mailbox no longer sends through Resend. The reply keeps our id.
func TestResendMessageIDLookup(t *testing.T) {
	for name, c := range map[string]struct {
		setup  func(w *world, srv *fakeResend)
		giveUp bool
	}{
		"not handed on yet": {func(_ *world, srv *fakeResend) {
			srv.onGet(func(rw http.ResponseWriter) {
				_, _ = rw.Write([]byte(`{"object":"email","id":"re_1","message_id":null}`))
			})
		}, false},
		"not found yet":    {func(*world, *fakeResend) {}, false},
		"Resend is broken": {func(_ *world, srv *fakeResend) { srv.onGet(func(rw http.ResponseWriter) { rw.WriteHeader(502) }) }, false},
		"a sending-only key": {func(_ *world, srv *fakeResend) {
			srv.onGet(func(rw http.ResponseWriter) {
				rw.WriteHeader(401)
				_, _ = rw.Write([]byte(`{"name":"restricted_api_key","message":"This API key is restricted to only send emails"}`))
			})
		}, true},
		"the mailbox sends another way": {func(w *world, srv *fakeResend) {
			srv.sesID("re_1", "<x@email.amazonses.com>")
			w.s.resendAPI = false
		}, true},
		"not an id we trust": {func(_ *world, srv *fakeResend) {
			srv.onGet(func(rw http.ResponseWriter) {
				_, _ = rw.Write([]byte(`{"message_id":"no brackets, spaces"}`))
			})
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			w, srv, _, mid := resendReply(t)
			if err := w.s.sendMessage(w.ctx, w.wid, mid, false); err != nil {
				t.Fatal(err)
			}
			ours := *w.message(mid).MsgID
			a := resendLookup(t, w, mid)
			c.setup(w, srv)
			err := w.s.recordResendMessageID(w.ctx, a)
			if errors.Is(err, errResendNoLookup) != c.giveUp || err == nil {
				t.Fatalf("err %v, want give up %v", err, c.giveUp)
			}
			worker := &resendMessageIDWorker{s: w.s}
			if werr := worker.Work(w.ctx, lookupJob(a, 1)); (werr == nil) != c.giveUp {
				t.Fatalf("first attempt: %v", werr)
			}
			if werr := worker.Work(w.ctx, lookupJob(a, resendLookupAttempts)); werr != nil {
				t.Fatalf("last attempt: %v", werr)
			}
			if got := *w.message(mid).MsgID; got != ours {
				t.Fatalf("Message-ID %s, want ours %s", got, ours)
			}
		})
	}
}

// A reply that is not confirmed has no Resend id, and no lookup is queued.
func TestResendUnconfirmedHasNoLookup(t *testing.T) {
	w, srv, _, mid := resendReply(t)
	srv.next(resendSays(409, "invalid_idempotent_request"))
	_ = w.s.sendMessage(w.ctx, w.wid, mid, false)
	if n := w.count(`SELECT count(*) FROM messages WHERE id = $1 AND provider_message_id IS NULL AND NOT delivery_meta ? 'resend_id'`, mid); n != 1 {
		t.Fatal("an unconfirmed reply has a Resend id")
	}
	if n := w.jobCount(jobs.ResendMessageIDArgs{}.Kind(), "message_id", mid.String()); n != 0 {
		t.Fatalf("%d lookups queued", n)
	}
}

func TestResendEmailID(t *testing.T) {
	for id, want := range map[string]string{
		"01a2ca64-2231-7b36-8569-56a4f8091368": "01a2ca64-2231-7b36-8569-56a4f8091368",
		"re_1":                                 "re_1",
		"":                                     "",
		"../emails":                            "",
		"a b":                                  "",
		strings.Repeat("a", 101):               "",
	} {
		if got := resendEmailID(id); got != want {
			t.Errorf("resendEmailID(%q) = %q, want %q", id, got, want)
		}
	}
}
