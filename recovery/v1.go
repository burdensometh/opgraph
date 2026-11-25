package recovery

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

// V1Record is the actual legacy wire format retained for migration exercises.
// It deliberately lacks the hash chain and artifact ownership introduced by v2.
type V1Record struct {
	Run     string          `json:"run"`
	Kind    string          `json:"kind"`
	Step    string          `json:"step,omitempty"`
	Attempt string          `json:"attempt,omitempty"`
	UnixMS  int64           `json:"unix_ms"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

func EncodeV1(w io.Writer, records []V1Record) error {
	enc := json.NewEncoder(w)
	for _, record := range records {
		if record.Run == "" || record.Kind == "" {
			return fmt.Errorf("legacy record requires run and kind")
		}
		if record.UnixMS == 0 {
			record.UnixMS = time.Now().UTC().UnixMilli()
		}
		if err := enc.Encode(record); err != nil {
			return err
		}
	}
	return nil
}

func DecodeV1(r io.Reader) ([]V1Record, error) {
	scanner := bufio.NewScanner(r)
	result := make([]V1Record, 0)
	for scanner.Scan() {
		var record V1Record
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return nil, err
		}
		if record.Run == "" || record.Kind == "" {
			return nil, fmt.Errorf("invalid legacy record %d", len(result)+1)
		}
		result = append(result, record)
	}
	return result, scanner.Err()
}
