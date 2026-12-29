package updates

import (
	"github.com/the-protobuf-project/runtime-go/link"
	table "github.com/the-protobuf-project/runtime-go/updates/gen/link"
	service "github.com/the-protobuf-project/runtime-go/updates/gen/tpp/updates/v1/link"
)

// Table says where the methods of the updates service are on a link: ids,
// channels and default deadlines. [DefaultTable] is the table of a link that
// carries this service alone. A product whose own service shares the link has
// other numbers: fill a Table from the constants of its generated code and give
// it to [WithTable].
type Table struct {
	Inspect, Offer, Upload, Apply, Confirm, Revert, Cancel, History link.Method
	Progress, Event                                                 link.Topic
}

// DefaultTable is the table of a link made with [Config].
func DefaultTable() Table {
	return Table{
		Inspect:  link.Method{ID: service.UpdatesInspectUpdateStatusID, Channel: service.UpdatesInspectUpdateStatusChannel, Deadline: service.UpdatesInspectUpdateStatusDeadline},
		Offer:    link.Method{ID: service.UpdatesOfferUpdateID, Channel: service.UpdatesOfferUpdateChannel, Deadline: service.UpdatesOfferUpdateDeadline},
		Upload:   link.Method{ID: service.UpdatesUploadImageID, Channel: service.UpdatesUploadImageChannel, Deadline: service.UpdatesUploadImageDeadline},
		Apply:    link.Method{ID: service.UpdatesApplyUpdateID, Channel: service.UpdatesApplyUpdateChannel, Deadline: service.UpdatesApplyUpdateDeadline},
		Confirm:  link.Method{ID: service.UpdatesConfirmUpdateID, Channel: service.UpdatesConfirmUpdateChannel, Deadline: service.UpdatesConfirmUpdateDeadline},
		Revert:   link.Method{ID: service.UpdatesRevertUpdateID, Channel: service.UpdatesRevertUpdateChannel, Deadline: service.UpdatesRevertUpdateDeadline},
		Cancel:   link.Method{ID: service.UpdatesCancelUpdateID, Channel: service.UpdatesCancelUpdateChannel, Deadline: service.UpdatesCancelUpdateDeadline},
		History:  link.Method{ID: service.UpdatesReplayUpdateAttemptsID, Channel: service.UpdatesReplayUpdateAttemptsChannel, Deadline: service.UpdatesReplayUpdateAttemptsDeadline},
		Progress: link.Topic{ID: service.UpdatesPublishUpdateProgressID, Channel: service.UpdatesPublishUpdateProgressChannel},
		Event:    link.Topic{ID: service.UpdatesPublishUpdateEventID, Channel: service.UpdatesPublishUpdateEventChannel, Acknowledged: true},
	}
}

// Config returns base with what the updates service needs: its channels, message
// size, names, streaming and the protobuf codec. Make the link with it, unless
// the product has a table of its own.
func Config(base link.Config) link.Config { return table.Config(base) }
