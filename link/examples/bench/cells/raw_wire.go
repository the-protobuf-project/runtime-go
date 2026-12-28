package cells

import (
	"fmt"

	benchv1 "example.test/gen/tpp/bench/v1"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ItemBytes returns the encoded items 0 to count-1 of FeedItemsResponse and SinkItemsRequest, which have the
// same two fields, each with n data bytes: the bytes of the raw layer, encoded once.
func ItemBytes(count, n int) [][]byte {
	data := fill(n)
	out := make([][]byte, count)
	for i := range out {
		b, err := proto.Marshal(&benchv1.FeedItemsResponse{Seq: int32(i), Data: data})
		if err != nil {
			panic(err) // a message of this size always encodes
		}
		out[i] = b
	}
	return out
}

// walk calls f for each field of an encoded message: its number, its wire type and its value (a number for a
// varint or a fixed field, the length of the bytes for a bytes field).
func walk(b []byte, f func(num protowire.Number, typ protowire.Type, v uint64)) error {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		var v uint64
		switch typ {
		case protowire.VarintType:
			v, n = protowire.ConsumeVarint(b)
		case protowire.Fixed32Type:
			var u uint32
			u, n = protowire.ConsumeFixed32(b)
			v = uint64(u)
		case protowire.BytesType:
			var p []byte
			p, n = protowire.ConsumeBytes(b)
			v = uint64(len(p))
		default:
			return fmt.Errorf("wire type %d: %w", typ, ErrReply)
		}
		if n < 0 {
			return protowire.ParseError(n)
		}
		b = b[n:]
		f(num, typ, v)
	}
	return nil
}

// ParseItem reads the seq and the length of the data of an encoded item; a field that is missing is 0, as
// proto3 leaves out a default value.
func ParseItem(b []byte) (seq int32, dataLen int, err error) {
	err = walk(b, func(num protowire.Number, _ protowire.Type, v uint64) {
		switch num {
		case 1:
			seq = int32(uint32(v))
		case 2:
			dataLen = int(v)
		}
	})
	return seq, dataLen, err
}

// ParseFeedRequest reads the count and the data_len of an encoded FeedItemsRequest.
func ParseFeedRequest(b []byte) (count, dataLen int, err error) {
	err = walk(b, func(num protowire.Number, _ protowire.Type, v uint64) {
		switch num {
		case 1:
			count = int(v)
		case 2:
			dataLen = int(v)
		}
	})
	return count, dataLen, err
}

// ParseSinkResponse reads the count and the byte total of an encoded SinkItemsResponse.
func ParseSinkResponse(b []byte) (count, total int64, err error) {
	err = walk(b, func(num protowire.Number, _ protowire.Type, v uint64) {
		switch num {
		case 1:
			count = int64(v)
		case 2:
			total = int64(v)
		}
	})
	return count, total, err
}

// SinkResponse returns the encoded SinkItemsResponse of the device.
func SinkResponse(count, total int64) []byte {
	b, err := proto.Marshal(&benchv1.SinkItemsResponse{Count: int32(count), Bytes: total})
	if err != nil {
		panic(err)
	}
	return b
}
