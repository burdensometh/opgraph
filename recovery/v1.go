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
	lines, err := DecodeV1Lines(r)
	if err != nil {
		return nil, err
	}
	result := make([]V1Record, 0, len(lines))
	for _, line := range lines {
		result = append(result, line.Record)
	}
	return result, nil
}

// V1Line pairs a decoded legacy record with the exact source line it came from.
// The migrator uses Number/raw bytes for ordering, provenance and the stable
// reentrancy key.
type V1Line struct {
	Number int
	Raw    []byte
	Record V1Record
}

// DecodeV1Lines decodes the legacy JSONL stream while retaining each raw line
// and its 1-based line number. It applies the same validation as DecodeV1.
func DecodeV1Lines(r io.Reader) ([]V1Line, error) {
	scanner := bufio.NewScanner(r)
	// Legacy payloads (digests, paths, small payloads) stay well under 1 MiB;
	// enlarge the default 64 KiB scanner limit to avoid surprises.
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	result := make([]V1Line, 0)
	lineNo := 0
	for scanner.Scan() {
		lineNo++
		raw := append([]byte(nil), scanner.Bytes()...)
		var record V1Record
		if err := json.Unmarshal(raw, &record); err != nil {
			return nil, err
		}
		if record.Run == "" || record.Kind == "" {
			return nil, fmt.Errorf("invalid legacy record %d", lineNo)
		}
		result = append(result, V1Line{Number: lineNo, Raw: raw, Record: record})
	}
	return result, scanner.Err()
}
