package email

import (
	"bytes"
	"strings"
	"testing"

	"github.com/jhillyerd/enmime/v2"

	"github.com/useopendesk/opendesk/internal/crypto"
)

// replyRefsAfterAnswer sends a reply on a new ticket, takes in the customer's answer to it
// with the given References header ("" for none), sends a second reply and returns our
// first reply's Message-ID, the answer's and the second reply's References.
func replyRefsAfterAnswer(t *testing.T, refs func(seed, sent string) string) (seed, sent, answer string, got []string) {
	w := newWorld(t)
	sink, port := startSink(t, w)
	m := w.mailbox(InboundIMAP, OutboundSMTP, func(m *mailboxRow, c *credentials) {
		m.Config = MailboxConfig{IMAPHost: "127.0.0.1", IMAPPort: 1, IMAPTLS: TLSImplicit, IMAPUsername: "u",
			SMTPHost: "127.0.0.1", SMTPPort: port, SMTPTLS: TLSStart, SMTPUsername: "support@acme.test"}
		c.Password = "imap-pass"
		c.SMTPPassword = "s3cret-pass"
	})
	from := customer()
	inMsg := w.messageFor(w.receive(m, fixture(t, "new_plain.eml", "{{FROM}}", from, "{{TO}}", "", "{{ID}}", "abc"+crypto.RandomString(6))))
	seed = *inMsg.MsgID
	first := w.agentReply(inMsg.TicketID, "Unplug it now.", "")
	if err := w.s.sendMessage(w.ctx, w.wid, first, false); err != nil {
		t.Fatal(err)
	}
	sent = *w.message(first).MsgID

	answer = "<a" + crypto.RandomString(8) + "@mail.customer.test>"
	hdr := "In-Reply-To: " + sent + "\n"
	if r := refs(seed, sent); r != "" {
		hdr += "References: " + r + "\n"
	}
	rin := w.receive(m, "From: Carla Customer <"+from+">\nTo: Acme Support <support@acme.test>\nSubject: Re: Printer is on fire\n"+
		"Date: Sat, 10 Oct 2026 10:00:00 +0000\nMessage-ID: "+answer+"\n"+hdr+"MIME-Version: 1.0\n"+
		"Content-Type: text/plain; charset=utf-8\n\nDone, it stopped smoking.\n")
	if rm := w.messageFor(rin); rm.TicketID != inMsg.TicketID {
		t.Fatalf("the answer went to ticket %s", rm.TicketID)
	}

	second := w.agentReply(inMsg.TicketID, "Glad to hear it.", "")
	if err := w.s.sendMessage(w.ctx, w.wid, second, false); err != nil {
		t.Fatal(err)
	}
	if len(sink.msgs) != 2 {
		t.Fatalf("sink got %d messages", len(sink.msgs))
	}
	env, err := enmime.ReadEnvelope(bytes.NewReader(sink.msgs[1].data))
	if err != nil {
		t.Fatal(err)
	}
	if g := env.GetHeader("In-Reply-To"); g != answer {
		t.Errorf("In-Reply-To = %q, want %q", g, answer)
	}
	return seed, sent, answer, strings.Fields(env.GetHeader("References"))
}

// An answer with In-Reply-To and no References still chains: our next reply's References
// start from the answer's In-Reply-To, so mail clients keep it in the conversation.
func TestReplyReferencesFromBareAnswer(t *testing.T) {
	_, sent, answer, got := replyRefsAfterAnswer(t, func(string, string) string { return "" })
	if want := []string{sent, answer}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("References = %v, want %v", got, want)
	}
}

// An answer with References passes them on as they are, with its own Message-ID last.
func TestReplyReferencesFromAnswerReferences(t *testing.T) {
	seed, sent, answer, got := replyRefsAfterAnswer(t, func(seed, sent string) string { return seed + " " + sent })
	if want := []string{seed, sent, answer}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("References = %v, want %v", got, want)
	}
}
