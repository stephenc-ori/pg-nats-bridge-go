package publish

import "testing"

func TestSubjectToken(t *testing.T) {
	cases := []struct{ in, want string }{
		{"orders", "orders"},
		{"order items", "order%20items"},
		{"a.b", "a%2Eb"},
		{"star*", "star%2A"},
		{"gt>", "gt%3E"},
		{"pct%20", "pct%2520"}, // '%' itself must be escaped: no collisions
		{"tab\tname", "tab%09name"},
	}
	for _, c := range cases {
		if got := SubjectToken(c.in); got != c.want {
			t.Errorf("SubjectToken(%q) = %q, want %q", c.in, got, c.want)
		}
	}
	// Distinct inputs must never collide.
	if SubjectToken("a.b") == SubjectToken("a%2Eb") {
		t.Error("encoding collision between a.b and a%2Eb")
	}
}

func TestSubjectEncodesUnsafeNames(t *testing.T) {
	ev := &Event{Schema: "public", Table: "order items"}
	if got, want := ev.Subject("pgcdc"), "pgcdc.public.order%20items"; got != want {
		t.Fatalf("Subject = %q, want %q", got, want)
	}
	// Always exactly three tokens, whatever the table is called.
	ev = &Event{Schema: "public", Table: "a.b"}
	if got, want := ev.Subject("pgcdc"), "pgcdc.public.a%2Eb"; got != want {
		t.Fatalf("Subject = %q, want %q", got, want)
	}
}

func TestSubjectsCover(t *testing.T) {
	tables := []Table{{Schema: "public", Name: "orders"}, {Schema: "billing", Name: "invoices"}}

	if err := subjectsCover([]string{"pgcdc.>"}, "pgcdc", tables); err != nil {
		t.Errorf("pgcdc.> should cover everything: %v", err)
	}
	if err := subjectsCover([]string{"pgcdc.public.*", "pgcdc.billing.*"}, "pgcdc", tables); err != nil {
		t.Errorf("scoped filters covering all published tables should pass: %v", err)
	}
	if err := subjectsCover([]string{"pgcdc.public.*"}, "pgcdc", tables); err == nil {
		t.Error("filter missing billing.invoices should fail")
	}
	if err := subjectsCover([]string{"other.>"}, "pgcdc", tables); err == nil {
		t.Error("unrelated filter should fail")
	}
	// No published tables: fall back to the representative subject.
	if err := subjectsCover([]string{"pgcdc.>"}, "pgcdc", nil); err != nil {
		t.Errorf("prefix-wide filter with no tables should pass: %v", err)
	}
	if err := subjectsCover([]string{"pgcdc.public.orders"}, "pgcdc", nil); err == nil {
		t.Error("narrow filter with no tables should fail")
	}
	// Encoded subject of a weird table name must be checked, not the raw one.
	weird := []Table{{Schema: "public", Name: "order items"}}
	if err := subjectsCover([]string{"pgcdc.public.*"}, "pgcdc", weird); err != nil {
		t.Errorf("wildcard should match the percent-encoded token: %v", err)
	}
}
