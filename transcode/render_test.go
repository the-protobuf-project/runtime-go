package transcode

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
	"github.com/the-protobuf-project/runtime-go/transcode/ws"
)

// A handler that returns what Send said once the client had left is no fault to
// report; any other error it cannot classify still is.
func TestAClientThatLeftIsNotAnUnclassifiedError(t *testing.T) {
	var logged bytes.Buffer
	h := &Handler{domain: "d"}
	h.options.Logger = slog.New(slog.NewTextHandler(&logged, nil))
	if got := h.asAPIError(fmt.Errorf("sending: %w", ws.ErrClosed)); got.Code != apierr.Cancelled || logged.Len() != 0 {
		t.Errorf("%v, logged %q", got.Code, logged.String())
	}
	if got := h.asAPIError(errors.New("disk")); got.Code != apierr.Internal || logged.Len() == 0 {
		t.Errorf("%v, logged %q", got.Code, logged.String())
	}
}
