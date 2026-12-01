package events

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestWatchReadReportsWhatLanded(t *testing.T) {
	gone := errors.New("not found")
	broken := errors.New("connection reset")
	store := tasks{
		"tasks/live":    task("tasks/live", false),
		"tasks/deleted": task("tasks/deleted", true),
	}
	get := func(ctx context.Context, name string) (*dynamicpb.Message, error) {
		if name == "tasks/broken" {
			return nil, broken
		}
		if r, ok := store[name]; ok {
			return r, nil
		}
		return nil, gone
	}
	w := NewWatch(WatchSpec[*dynamicpb.Message]{
		Pattern: "tasks/*", Get: get,
		NotFound: func(err error) bool { return errors.Is(err, gone) },
	})
	ctx := context.Background()
	if u, err := w.Read(ctx, "tasks/live"); err != nil || u.Deleted || u.Record == nil || u.Name != "tasks/live" {
		t.Errorf("a live record read as %+v, %v", u, err)
	}
	if u, err := w.Read(ctx, "tasks/deleted"); err != nil || !u.Deleted || u.Record == nil {
		t.Errorf("a soft-deleted record read as %+v, %v; want Deleted with the record", u, err)
	}
	if u, err := w.Read(ctx, "tasks/purged"); err != nil || !u.Deleted || u.Record != nil {
		t.Errorf("a missing record read as %+v, %v; want Deleted without a record", u, err)
	}
	if _, err := w.Read(ctx, "tasks/broken"); !errors.Is(err, broken) {
		t.Errorf("a failed read returned %v, want its error", err)
	}

	custom := NewWatch(WatchSpec[*dynamicpb.Message]{Pattern: "tasks/*", Get: get, Deleted: func(*dynamicpb.Message) bool { return true }})
	if u, _ := custom.Read(ctx, "tasks/live"); !u.Deleted {
		t.Error("WatchSpec.Deleted was not consulted")
	}
}

// tasks is a store of test records by name.
type tasks map[string]*dynamicpb.Message

func (s tasks) get(_ context.Context, name string) (*dynamicpb.Message, error) {
	if r, ok := s[name]; ok {
		return r, nil
	}
	return nil, errors.New("not found")
}

// taskType is a message with a name and a delete_time, as an AIP-164
// soft-deletable resource has.
var taskType = func() protoreflect.MessageDescriptor {
	fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:       new("watch_test.proto"),
		Package:    new("events.test"),
		Syntax:     new("proto3"),
		Dependency: []string{"google/protobuf/timestamp.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: new("Task"),
			Field: []*descriptorpb.FieldDescriptorProto{
				{Name: new("name"), Number: new(int32(1)), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), JsonName: new("name")},
				{Name: new("delete_time"), Number: new(int32(2)), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), TypeName: new(".google.protobuf.Timestamp"), JsonName: new("deleteTime")},
			},
		}},
	}, protoregistry.GlobalFiles)
	if err != nil {
		panic(err)
	}
	return fd.Messages().Get(0)
}()

func task(name string, deleted bool) *dynamicpb.Message {
	m := dynamicpb.NewMessage(taskType)
	m.Set(taskType.Fields().ByName("name"), protoreflect.ValueOfString(name))
	if deleted {
		m.Set(taskType.Fields().ByName("delete_time"), protoreflect.ValueOfMessage(timestamppb.Now().ProtoReflect()))
	}
	return m
}
