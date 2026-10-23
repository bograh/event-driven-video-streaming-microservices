// Package topics names the per-consumer-group dead-letter and redrive topics (ADR-0055, ADR-0056).
package topics

import "strings"

// DLT returns the dead-letter topic of group for records from topic.
func DLT(topic, group string) string { return topic + "." + group + ".dlt" }

// Redrive returns the topic that replayed records of group are copied to.
func Redrive(topic, group string) string { return topic + "." + group + ".redrive" }

// Original returns the topic a record on group's redrive topic originally came from.
// Other topics are returned unchanged.
func Original(topic, group string) string {
	return strings.TrimSuffix(topic, "."+group+".redrive")
}
