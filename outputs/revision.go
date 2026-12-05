package outputs

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"opgraph/model"
)

var (
	// ErrMalformedReference is returned for an interpolation expression that
	// cannot be parsed, for example "${step." with no closing brace.
	ErrMalformedReference = errors.New("malformed output reference")
	// ErrCrossRunReference is returned for run-qualified references such as
	// "${other-run.step.output}". Inputs may only bind within the current run.
	ErrCrossRunReference = errors.New("cross-run output references are not allowed")
	// ErrMissingOutput is returned at binding time when the upstream step has
	// not published the referenced output revision yet.
	ErrMissingOutput = errors.New("referenced output is not available")
	// ErrTypeMismatch is returned when a produced or bound value does not
	// match the declared output type.
	ErrTypeMismatch = errors.New("output value does not match the declared type")
	// ErrUnknownSelector is returned when value_from does not name an
	// intrinsic result field of the operation.
	ErrUnknownSelector = errors.New("unknown output selector")
)

// Ref is one parsed "${step.output}" expression. Run is empty for the normal
// same-run form and populated only when the user wrote a run-qualified
// three-segment expression, which is always rejected.
type Ref struct {
	Run    string
	Step   string
	Output string
	Raw    string
}

// ParseRef parses the body of an interpolation expression without the
// surrounding "${" and "}".
func ParseRef(expr string) (Ref, error) {
	body := strings.TrimSpace(expr)
	if body == "" {
		return Ref{}, fmt.Errorf("%w: empty expression", ErrMalformedReference)
	}
	parts := strings.Split(body, ".")
	switch len(parts) {
	case 2:
	case 3:
		return Ref{}, fmt.Errorf("%w: %s", ErrCrossRunReference, body)
	default:
		return Ref{}, fmt.Errorf("%w: %s", ErrMalformedReference, body)
	}
	for _, part := range parts {
		if part == "" || !safeIdent(part) {
			return Ref{}, fmt.Errorf("%w: %s", ErrMalformedReference, body)
		}
	}
	if len(parts) == 3 {
		return Ref{Run: parts[0], Step: parts[1], Output: parts[2], Raw: body}, nil
	}
	return Ref{Step: parts[0], Output: parts[1], Raw: body}, nil
}

// ScanReferences returns every reference embedded in text, in order of first
// appearance and deduplicated. A lone "$" not followed by "{" is literal text.
func ScanReferences(text string) ([]Ref, error) {
	seen := map[string]bool{}
	result := make([]Ref, 0)
	for {
		start := strings.Index(text, "${")
		if start < 0 {
			return result, nil
		}
		rest := text[start+2:]
		end := strings.Index(rest, "}")
		if end < 0 {
			return nil, fmt.Errorf("%w: %s", ErrMalformedReference, text[start:])
		}
		ref, err := ParseRef(rest[:end])
		if err != nil {
			return nil, err
		}
		if !seen[ref.Raw] {
			seen[ref.Raw] = true
			result = append(result, ref)
		}
		text = rest[end+1:]
	}
}

// Resolved is the typed value a Lookup returned together with the revision
// coordinates it was pinned to.
type Resolved struct {
	Value  model.OutputValue
	Pinned model.InputRef
}

// Lookup resolves one reference at binding time. Implementations own the
// revision catalogue and must fill the pin coordinates completely.
type Lookup func(Ref) (Resolved, error)

// Render interpolates every "${...}" expression in text using lookup. The
// pinned references are returned in order of first appearance, deduplicated,
// so the caller can persist exactly what each attempt read.
func Render(text string, lookup Lookup) (string, []model.InputRef, error) {
	var refs []model.InputRef
	seen := map[string]bool{}
	var out strings.Builder
	for {
		start := strings.Index(text, "${")
		if start < 0 {
			out.WriteString(text)
			break
		}
		out.WriteString(text[:start])
		rest := text[start+2:]
		end := strings.Index(rest, "}")
		ref, err := ParseRef(rest[:end])
		if err != nil {
			return "", nil, err
		}
		resolved, err := lookup(ref)
		if err != nil {
			return "", nil, err
		}
		rendered, err := Canonical(resolved.Value)
		if err != nil {
			return "", nil, err
		}
		out.WriteString(rendered)
		if !seen[ref.Raw] {
			seen[ref.Raw] = true
			refs = append(refs, resolved.Pinned)
		}
		text = rest[end+1:]
	}
	return out.String(), refs, nil
}

// Canonical renders a typed value to its single canonical wire form.
func Canonical(v model.OutputValue) (string, error) {
	switch v.Type {
	case model.OutputString, model.OutputDigest:
		return v.String, nil
	case model.OutputInteger:
		return strconv.FormatInt(v.Integer, 10), nil
	default:
		return "", fmt.Errorf("%w: unknown type %q", ErrTypeMismatch, v.Type)
	}
}

// ValueDigest hashes the typed value with a type tag so equal strings of
// different types never collide.
func ValueDigest(v model.OutputValue) (string, error) {
	canonical, err := Canonical(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256([]byte(string(v.Type) + "\x00" + canonical))
	return hex.EncodeToString(sum[:]), nil
}

// SelectorType maps an operation kind and a value_from selector to the
// intrinsic value's type. ok is false when the operation does not expose that
// selector.
func SelectorType(kind, selector string) (model.OutputType, bool) {
	switch selector {
	case "path", "content":
		return model.OutputString, true
	case "digest":
		if kind == "write_file" || kind == "append_file" {
			return model.OutputDigest, true
		}
	case "size":
		if kind == "write_file" || kind == "append_file" {
			return model.OutputInteger, true
		}
	}
	return "", false
}

// Intrinsics are the result fields available to value_from after an effect.
type Intrinsics struct {
	Kind    string
	Path    string
	Content string
	Digest  string
	Size    int64
}

func (in Intrinsics) selectValue(selector string) (model.OutputValue, bool) {
	switch selector {
	case "path":
		return model.OutputValue{Type: model.OutputString, String: in.Path}, true
	case "content":
		return model.OutputValue{Type: model.OutputString, String: in.Content}, true
	case "digest":
		return model.OutputValue{Type: model.OutputDigest, String: in.Digest}, true
	case "size":
		return model.OutputValue{Type: model.OutputInteger, Integer: in.Size}, true
	default:
		return model.OutputValue{}, false
	}
}

// BuildRevision constructs the immutable revision record for one successful
// attempt, checking every declared output against its selector and type
// before any revision is published.
func BuildRevision(spec model.StepSpec, runID, attemptID string, revision int, in Intrinsics, now time.Time) (model.OutputRevision, error) {
	values := map[string]model.OutputValue{}
	names := map[string]bool{}
	for _, out := range spec.Outputs {
		if out.Name == "" || names[out.Name] {
			return model.OutputRevision{}, fmt.Errorf("step %s declares a duplicate or empty output name", spec.ID)
		}
		names[out.Name] = true
		selectorType, ok := SelectorType(in.Kind, out.ValueFrom)
		if !ok {
			return model.OutputRevision{}, fmt.Errorf("%w: step %s output %s selector %q is not available on %s", ErrUnknownSelector, spec.ID, out.Name, out.ValueFrom, in.Kind)
		}
		if selectorType != out.Type {
			return model.OutputRevision{}, fmt.Errorf("%w: step %s output %s declares %s but selector %q yields %s", ErrTypeMismatch, spec.ID, out.Name, out.Type, out.ValueFrom, selectorType)
		}
		value, ok := in.selectValue(out.ValueFrom)
		if !ok {
			return model.OutputRevision{}, fmt.Errorf("%w: step %s output %s", ErrUnknownSelector, spec.ID, out.Name)
		}
		if value.Type != out.Type {
			return model.OutputRevision{}, fmt.Errorf("%w: step %s output %s produced %s", ErrTypeMismatch, spec.ID, out.Name, value.Type)
		}
		values[out.Name] = value
	}
	record := model.OutputRevision{
		RunID:     runID,
		StepID:    spec.ID,
		AttemptID: attemptID,
		Revision:  revision,
		Values:    values,
		CreatedAt: now.UTC(),
	}
	digest, err := revisionDigest(record)
	if err != nil {
		return model.OutputRevision{}, err
	}
	record.Digest = digest
	return record, nil
}

// revisionDigest hashes identity plus the fully typed value set. Map keys are
// emitted in sorted order so the digest is deterministic.
func revisionDigest(rev model.OutputRevision) (string, error) {
	names := make([]string, 0, len(rev.Values))
	for name := range rev.Values {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	fmt.Fprintf(&b, "run=%s\nstep=%s\nattempt=%s\nrevision=%d\n", rev.RunID, rev.StepID, rev.AttemptID, rev.Revision)
	for _, name := range names {
		canonical, err := Canonical(rev.Values[name])
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "output=%s type=%s value=%s\n", name, rev.Values[name].Type, canonical)
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:]), nil
}

func safeIdent(v string) bool {
	for _, r := range v {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			continue
		}
		return false
	}
	return true
}
