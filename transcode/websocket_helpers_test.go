package transcode_test

import (
	"context"
	"time"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// ctxTimeout is a context that ends after d.
func ctxTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// transcodeError is a failure with the HTTP status of a code that has it.
func transcodeError(status int) error {
	code := apierr.Internal
	switch status {
	case 401:
		code = apierr.Unauthenticated
	case 403:
		code = apierr.PermissionDenied
	}
	return apierr.New(code, "refused")
}
