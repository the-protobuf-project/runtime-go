package updates

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	updatesv1 "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1"
)

// The chunk sizes: the device chooses, and never more than a message holds.
const (
	defaultChunk = 192
	maxChunk     = 240
)

// upload makes one UploadImage call: the chunks from offset, which is what the
// device holds, then the end and the answer. A call that fails is in the record,
// and the next status says what it brought. The error is of the image or of ctx.
func (r *run) upload(ctx context.Context, offset int64) error {
	size := int64(r.rel.manifest.ImageSize)
	from := offset
	if from >= size { // the device has every byte and saw no end: the last chunk again brings it
		from = size - (size-1)%int64(r.chunk) - 1
	}
	r.from, r.sent = offset, 0
	r.rec.Resent += max(0, r.high-from)
	r.rec.Segments++
	r.rec.Calls++

	call, cancel := context.WithTimeout(ctx, r.opt.Segment)
	defer cancel()
	s, err := r.h.l.OpenStream(call, r.h.table.Upload, nil)
	if err != nil {
		return r.uploadFailed(ctx, err)
	}
	defer func() { _ = s.Close() }()
	if err = r.chunks(call, s, from, size); err != nil {
		var bad *imageError
		if errors.As(err, &bad) {
			return bad
		}
		if !errors.Is(err, link.ErrNotFound) { // not found: the device answered before the end
			return r.uploadFailed(ctx, err)
		}
	}
	var a *updatesv1.UploadImageResponse
	if err = s.Result(call, &a); err != nil {
		return r.uploadFailed(ctx, err)
	}
	r.rec.LastByte = r.h.now()
	if why := Reason(a.GetReason()); why == ReasonBusy || why == ReasonBatteryLow {
		r.sent = 0 // a pause, not an upload that brought nothing
		return sleep(ctx, retryAfter(a.GetRetryDelay().AsDuration()))
	}
	return nil
}

// chunks sends the image from off to its end, then the end of the stream.
func (r *run) chunks(ctx context.Context, s *link.Stream, off, size int64) error {
	buf := make([]byte, r.chunk)
	for off < size {
		b := buf[:min(int64(len(buf)), size-off)]
		if n, err := r.rel.image.ReadAt(b, off); n < len(b) {
			return &imageError{fmt.Errorf("updates: read the image at %d: %w", off, err)}
		}
		if err := s.Send(ctx, &updatesv1.UploadImageRequest{AttemptId: int32(r.rec.ID), Offset: off, Data: b}); err != nil {
			return err
		}
		r.stamp(&r.rec.FirstByte)
		off += int64(len(b))
		r.rec.BytesSent += int64(len(b))
		r.sent += int64(len(b))
		r.high = max(r.high, off)
	}
	return s.CloseSend(ctx)
}

// uploadFailed notes an upload that ended without an answer. A lost session and
// a device that still writes are pauses: they do not count towards a stall.
func (r *run) uploadFailed(ctx context.Context, err error) error {
	if errors.Is(err, link.ErrUnavailable) || errors.Is(err, link.ErrNotOpen) {
		r.sent = 0
	}
	return r.callFailed(ctx, "UploadImage", err)
}

// imageError is an image that could not be read: nothing that a repeat would mend.
type imageError struct{ err error }

func (e *imageError) Error() string { return e.err.Error() }
func (e *imageError) Unwrap() error { return e.err }

// stalled counts the uploads in a row that sent chunks and brought the device no byte.
func (r *run) stalled(offset int64) bool {
	switch {
	case r.sent == 0:
	case offset > r.from:
		r.idle = 0
	default:
		r.idle++
	}
	r.sent = 0
	return r.idle >= 3
}

// retryAfter is the pause that a device asked for, within reason.
func retryAfter(d time.Duration) time.Duration {
	if d <= 0 || d > 30*time.Second {
		return 2 * time.Second
	}
	return d
}

// sleep waits for d or the end of ctx.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
