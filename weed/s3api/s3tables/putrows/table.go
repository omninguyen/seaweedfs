package putrows

import (
	"fmt"

	"github.com/apache/iceberg-go/table"
)

const (
	// encryptionKeyProperty marks a table that uses Iceberg table encryption.
	encryptionKeyProperty = "encryption.key-id"
	// topicProperty marks a table a message queue topic is copied into; its
	// snapshots carry the topic's offsets, which a PutRows snapshot would not.
	// It is topictable.TopicProperty, named here to keep that package out.
	topicProperty = "seaweedfs.mq.topic"
)

// CheckTable refuses a table PutRows does not write, before a row is read:
// format v1, a table that uses Iceberg table encryption, and a table a topic
// is copied into. The columns and partition spec are NewValidator's to check.
func CheckTable(meta table.Metadata) error {
	if meta == nil {
		return fmt.Errorf("the table has no metadata")
	}
	if v := meta.Version(); v < 2 {
		return fmt.Errorf("the table is format v%d; PutRows writes format v2 and v3 tables", v)
	}
	if _, ok := meta.Properties()[encryptionKeyProperty]; ok {
		return fmt.Errorf("the table uses Iceberg table encryption, which PutRows does not write")
	}
	for range meta.EncryptionKeys() {
		return fmt.Errorf("the table uses Iceberg table encryption, which PutRows does not write")
	}
	if topic, ok := meta.Properties()[topicProperty]; ok {
		return fmt.Errorf("the table holds the copy of topic %s, which only the topic's copy job writes", topic)
	}
	return nil
}
