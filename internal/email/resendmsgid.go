package email

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"

	"github.com/useopendesk/opendesk/internal/db"
	"github.com/useopendesk/opendesk/internal/jobs"
)

// Resend's API gives the email it takes an id at once and its Message-ID (Amazon SES's) a
// moment later, once the email is handed on. The Message-ID is read back with
// GET /emails/{id}, which needs a key with full access: with a sending-only key the reply
// keeps the Message-ID opendesk wrote, as before.
const (
	// resendLookupDelay is how long after the send the Message-ID is first asked for.
	resendLookupDelay = 20 * time.Second
	// resendLookupAttempts bounds the tries: River's backoff spreads them over about a quarter of an hour.
	resendLookupAttempts = 6
)

var resendIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)

// resendEmailID is the id in Resend's answer, or "" when it does not look like one.
func resendEmailID(id string) string {
	if resendIDRe.MatchString(id) {
		return id
	}
	return ""
}

// recordResendID keeps the id Resend gave reply mid on it (provider_message_id, and
// delivery_meta.resend_id for the API), and queues the lookup of its Message-ID.
func (s *service) recordResendID(ctx context.Context, tx pgx.Tx, wid, mid, mailboxID uuid.UUID, id string) error {
	tag, err := tx.Exec(ctx, `UPDATE messages SET provider_message_id = $3, delivery_meta = delivery_meta || jsonb_build_object('resend_id', $3::text)
		WHERE workspace_id = $1 AND id = $2
		AND NOT EXISTS (SELECT 1 FROM messages o WHERE o.workspace_id = $1 AND o.provider_message_id = $3 AND o.id <> $2)`, wid, mid, id)
	if err != nil || tag.RowsAffected() == 0 || mailboxID == uuid.Nil {
		return err
	}
	_, err = s.d.Jobs.InsertTx(ctx, tx, jobs.ResendMessageIDArgs{WorkspaceID: wid, MessageID: mid, MailboxID: mailboxID, ResendID: id},
		&river.InsertOpts{Queue: jobs.QueueEmail, MaxAttempts: resendLookupAttempts, ScheduledAt: time.Now().Add(resendLookupDelay)})
	return err
}

type resendMessageIDWorker struct {
	river.WorkerDefaults[jobs.ResendMessageIDArgs]
	s *service
}

func (w *resendMessageIDWorker) Timeout(*river.Job[jobs.ResendMessageIDArgs]) time.Duration {
	return httpTimeout + 10*time.Second
}

func (w *resendMessageIDWorker) Work(ctx context.Context, job *river.Job[jobs.ResendMessageIDArgs]) error {
	err := w.s.recordResendMessageID(ctx, job.Args)
	if errors.Is(err, errResendNoLookup) {
		w.s.log.Info("Resend Message-ID not read", "workspace_id", job.Args.WorkspaceID, "message_id", job.Args.MessageID, "reason", err.Error())
		return nil
	}
	if err != nil && job.Attempt >= job.MaxAttempts {
		w.s.log.Warn("Resend Message-ID not read, given up", "workspace_id", job.Args.WorkspaceID, "message_id", job.Args.MessageID,
			"attempts", job.Attempt, "reason", safeError(err))
		return nil
	}
	return err
}

// errResendNoLookup: the Message-ID cannot be read, and asking again would not change that.
var errResendNoLookup = errors.New("lookup not possible")

type resendLookupError struct{ msg string }

func (e *resendLookupError) Error() string { return e.msg }
func (e *resendLookupError) Unwrap() error { return errResendNoLookup }

// recordResendMessageID reads the Message-ID Resend gave a reply and stores it as the
// reply's email_message_id, where threading looks (findThread, and the References of the
// ticket's next reply). The id opendesk wrote never reached the customer.
func (s *service) recordResendMessageID(ctx context.Context, a jobs.ResendMessageIDArgs) error {
	m, err := loadMailbox(ctx, s.d.DB.Pool, a.WorkspaceID, a.MailboxID)
	if db.IsNotFound(err) {
		return &resendLookupError{"the mailbox is gone"}
	}
	if err != nil {
		return err
	}
	if !s.usesResendAPI(m) {
		return &resendLookupError{"the mailbox no longer sends through Resend's API"}
	}
	creds, err := s.openCreds(m)
	if err != nil {
		return &resendLookupError{"the mailbox's key could not be read"}
	}
	msgID, err := s.resendMessageID(ctx, creds.smtpPassword(), a.ResendID)
	if err != nil {
		return err
	}
	_, err = s.d.DB.Pool.Exec(ctx, `UPDATE messages SET email_message_id = $4
		WHERE workspace_id = $1 AND id = $2 AND provider_message_id = $3 AND direction = 'outbound'`, a.WorkspaceID, a.MessageID, a.ResendID, msgID)
	if db.IsUniqueViolation(err, "") {
		return &resendLookupError{"another message has that Message-ID"}
	}
	return err
}

// resendMessageID asks Resend for email id's Message-ID. The request goes to Resend's own
// address only: a redirect is not followed.
func (s *service) resendMessageID(ctx context.Context, apiKey, id string) (string, error) {
	if resendEmailID(id) == "" {
		return "", &resendLookupError{"no Resend id"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.resendBase+"/emails/"+url.PathEscape(id), nil)
	if err != nil {
		return "", &resendLookupError{"the request could not be made"}
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	client := *s.http
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return "", errors.New("Resend could not be reached")
	}
	defer resp.Body.Close()
	var ans struct {
		MessageID string `json:"message_id"`
		Name      string `json:"name"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&ans)
	switch code := resp.StatusCode; {
	case code >= 200 && code < 300:
		if v := normalizeMsgID(headerSafe(ans.MessageID)); v != "" {
			return v, nil
		}
		// Not handed on yet.
		return "", errors.New("Resend has no Message-ID for the email yet")
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		// A sending-only key may not read emails (restricted_api_key).
		return "", &resendLookupError{"the mailbox's Resend key may not read emails"}
	case code == http.StatusNotFound || code == http.StatusTooManyRequests || code >= 500:
		return "", errors.New("Resend did not give the email: " + http.StatusText(code))
	default:
		return "", &resendLookupError{"Resend refused the request: " + http.StatusText(code)}
	}
}
