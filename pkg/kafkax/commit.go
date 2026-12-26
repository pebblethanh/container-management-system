package kafkax

import (
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type (
	kmsgCommitRequest  = kmsg.OffsetCommitRequest
	kmsgCommitResponse = kmsg.OffsetCommitResponse
)

func commitError(res *kmsgCommitResponse, err error) error {
	if err != nil || res == nil {
		return err
	}
	for _, t := range res.Topics {
		for _, p := range t.Partitions {
			if e := kerr.ErrorForCode(p.ErrorCode); e != nil {
				return fmt.Errorf("%s/%d: %w", t.Topic, p.Partition, e)
			}
		}
	}
	return nil
}
