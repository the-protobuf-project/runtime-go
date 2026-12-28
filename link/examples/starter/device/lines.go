package device

import (
	"fmt"

	table "github.com/the-protobuf-project/runtime-go/link/examples/starter/generated/device/link"
)

// BannerMQTT is the first line of a device program over a broker, without the
// "device: " that the program puts in front: the program, the broker, the topic
// prefix and the device_id. The C device says the same for UDP.
func BannerMQTT(broker, prefix, id string) string {
	return fmt.Sprintf("starter_device (Go, runtime-go), MQTT %s, prefix %s, device %s", broker, prefix, id)
}

// TableLine says what the generated table of the device holds, without the
// "device: " in front; the host prints the same numbers.
func TableLine() string {
	return fmt.Sprintf("table: %d names, names digest 0x%08x, schema digest 0x%08x",
		table.NamesCount, table.NamesDigests[len(table.NamesDigests)-1], table.SchemaDigest)
}
