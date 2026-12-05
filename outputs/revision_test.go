package outputs

import (
	"errors"
	"testing"
	"time"

	"opgraph/model"
)

func TestParseRef(t *testing.T) {
	ref, err := ParseRef("prepare.manifest")
	if err != nil {
		t.Fatal(err)
	}
	if ref.Step != "prepare" || ref.Output != "manifest" || ref.Run != "" {
		t.Fatalf("unexpected ref %+v", ref)
	}
	if _, err = ParseRef("other-run.prepare.manifest"); !errors.Is(err, ErrCrossRunReference) {
		t.Fatalf("cross-run ref: got %v", err)
	}
	for _, bad := range []string{"prepare", "prepare.manifest.extra.two", ".manifest", "prepare.", "pre pare.manifest"} {
		if _, err = ParseRef(bad); !errors.Is(err, ErrMalformedReference) {
			t.Fatalf("malformed %q: got %v", bad, err)
		}
	}
}

func TestScanReferencesDedupesAndRejectsMalformed(t *testing.T) {
	refs, err := ScanReferences("${a.x}-${b.y}-${a.x}")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 2 || refs[0].Step != "a" || refs[1].Step != "b" {
		t.Fatalf("refs=%+v", refs)
	}
	if _, err = ScanReferences("literal ${a.x"); !errors.Is(err, ErrMalformedReference) {
		t.Fatalf("got %v", err)
	}
	literal, err := ScanReferences("price is $5 today")
	if err != nil || len(literal) != 0 {
		t.Fatalf("bare dollar must stay literal: refs=%+v err=%v", literal, err)
	}
}

func TestRenderPinsTypedValuesAndRefs(t *testing.T) {
	lookup := func(ref Ref) (Resolved, error) {
		if ref.Step == "missing" {
			return Resolved{}, ErrMissingOutput
		}
		value := model.OutputValue{Type: model.OutputInteger, Integer: 42}
		digest, _ := ValueDigest(value)
		return Resolved{Value: value, Pinned: model.InputRef{RunID: "r1", StepID: ref.Step, Output: ref.Output, AttemptID: "a-1", Revision: 1, Type: model.OutputInteger, ValueDigest: digest}}, nil
	}
	rendered, refs, err := Render("count=${count.total} again=${count.total}", lookup)
	if err != nil {
		t.Fatal(err)
	}
	if rendered != "count=42 again=42" {
		t.Fatalf("rendered=%q", rendered)
	}
	if len(refs) != 1 || refs[0].Revision != 1 || refs[0].ValueDigest == "" {
		t.Fatalf("refs=%+v", refs)
	}
	if _, _, err = Render("${missing.x}", lookup); !errors.Is(err, ErrMissingOutput) {
		t.Fatalf("got %v", err)
	}
}

func TestCanonicalAndValueDigestAreTypeSensitive(t *testing.T) {
	s := model.OutputValue{Type: model.OutputString, String: "7"}
	n := model.OutputValue{Type: model.OutputInteger, Integer: 7}
	cs, _ := Canonical(s)
	cn, _ := Canonical(n)
	if cs != "7" || cn != "7" {
		t.Fatalf("canonical forms %q %q", cs, cn)
	}
	ds, _ := ValueDigest(s)
	dn, _ := ValueDigest(n)
	if ds == dn {
		t.Fatal("typed digests must not collide across types")
	}
}

func TestBuildRevisionChecksDeclaredTypesAndDigestsStable(t *testing.T) {
	spec := model.StepSpec{ID: "publish", Outputs: []model.OutputSpec{
		{Name: "path", Type: model.OutputString, ValueFrom: "path"},
		{Name: "size", Type: model.OutputInteger, ValueFrom: "size"},
		{Name: "hash", Type: model.OutputDigest, ValueFrom: "digest"},
	}}
	in := Intrinsics{Kind: "write_file", Path: "out.txt", Content: "hello", Digest: "d1", Size: 9}
	rev, err := BuildRevision(spec, "r1", "attempt-2", 2, in, time.Unix(1700000000, 0))
	if err != nil {
		t.Fatal(err)
	}
	if rev.Revision != 2 || len(rev.Values) != 3 || rev.Values["size"].Integer != 9 || rev.Digest == "" {
		t.Fatalf("revision=%+v", rev)
	}
	again, _ := BuildRevision(spec, "r1", "attempt-2", 2, in, time.Unix(1800000000, 0))
	if again.Digest != rev.Digest {
		t.Fatal("revision digest must be time-independent and deterministic")
	}

	badType := model.StepSpec{ID: "publish", Outputs: []model.OutputSpec{{Name: "size", Type: model.OutputString, ValueFrom: "size"}}}
	if _, err = BuildRevision(badType, "r1", "a", 1, in, time.Now()); !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("type mismatch: got %v", err)
	}
	badSelector := model.StepSpec{ID: "publish", Outputs: []model.OutputSpec{{Name: "d", Type: model.OutputDigest, ValueFrom: "digest"}}}
	if _, err = BuildRevision(badSelector, "r1", "a", 1, Intrinsics{Kind: "synthesize", Digest: "x"}, time.Now()); !errors.Is(err, ErrUnknownSelector) {
		t.Fatalf("selector unavailable on synthesize: got %v", err)
	}
}
