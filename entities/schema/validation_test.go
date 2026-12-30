//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package schema

import (
	"fmt"
	"regexp"
	"regexp/syntax"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateOKClassName(t *testing.T) {
	for _, name := range []string{
		"A",
		"FooBar",
		"FooBar2",
		"Foo_______bar__with_numbers___1234567890_and_2",
		"C_123456___foo_bar_2",
		"NormalClassNameWithNumber1",
		"Normal__Class__Name__With__Number__1",
		"CClassName",
		"ThisClassNameHasExactly255Characters_MaximumAllowed____________________qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ValidateClassName(name)
			assert.NoError(t, err)
		})
	}
}

func TestFailValidateBadClassName(t *testing.T) {
	for _, name := range []string{
		"",
		"Foo Bar",
		"foo",
		"fooBar",
		"_foo",
		"ThisClassNameHasMoreThan255Characters_MaximumAllowed____________________qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890",
		"_String", "string",
		"_DateTime", "dateTime", "datetime",
		"_Int", "int",
		"_Float", "float",
		"_Boolean", "boolean",
		"_ID", "id",
		"_FieldSet", "fieldSet", "fieldset",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ValidateClassName(name)
			assert.Error(t, err)
		})
	}
}

func TestValidateOKPropertyName(t *testing.T) {
	for _, name := range []string{
		"fooBar",
		"fooBar2",
		"_fooBar2",
		"intField",
		"hasAction",
		"_foo_bar_2",
		"______foo_bar_2",
		"___123456___foo_bar_2",
		"a_very_Long_property_Name__22_with_numbers_9",
		"a_very_Long_property_Name__22_with_numbers_9880888800888800008",
		"FooBar",
		"ThisPropertyNameHasExactly231Characters_MaximumAllowed______________________________qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ValidatePropertyName(name)
			assert.NoError(t, err)
		})
	}
}

func TestFailValidateBadPropertyName(t *testing.T) {
	for _, name := range []string{
		"foo Bar",
		"a_very_Long_property_Name__22_with-dash_9",
		"1_FooBar",
		"ThisPropertyNameHasMoreThan231Characters_MaximumAllowed______________________________qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ValidatePropertyName(name)
			assert.Error(t, err)
		})
	}
}

func TestValidateReservedPropertyName(t *testing.T) {
	type args struct {
		name string
	}
	tests := []struct {
		name    string
		args    args
		wantErr bool
	}{
		{
			name: "Reserved name: _additional",
			args: args{
				name: "_additional",
			},
			wantErr: true,
		},
		{
			name: "Reserved name: id",
			args: args{
				name: "id",
			},
			wantErr: true,
		},
		{
			name: "Reserved name: _id",
			args: args{
				name: "_id",
			},
			wantErr: true,
		},
		{
			name: "Reserved on create only: _creationTimeUnix",
			args: args{
				name: "_creationTimeUnix",
			},
			wantErr: false,
		},
		{
			name: "Reserved on create only: _lastUpdateTimeUnix",
			args: args{
				name: "_lastUpdateTimeUnix",
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateReservedPropertyName(tt.args.name); (err != nil) != tt.wantErr {
				t.Errorf("ValidateReservedPropertyName() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestValidateReservedPropertyNameIgnoringCase(t *testing.T) {
	tests := []struct {
		input   string
		wantErr bool
	}{
		{input: "_additional", wantErr: true},
		{input: "_id", wantErr: true},
		{input: "id", wantErr: true},
		{input: "_ID", wantErr: true},
		{input: "_Id", wantErr: true},
		{input: "_iD", wantErr: true},
		{input: "ID", wantErr: true},
		{input: "Id", wantErr: true},
		{input: "iD", wantErr: true},
		{input: "_ADDITIONAL", wantErr: true},
		{input: "_Additional", wantErr: true},
		{input: "_creationTimeUnix", wantErr: true},
		{input: "_lastUpdateTimeUnix", wantErr: true},
		{input: "_CreationTimeUnix", wantErr: true},
		{input: "_LASTUPDATETIMEUNIX", wantErr: true},
		{input: "_idx", wantErr: false},
		{input: "my_id", wantErr: false},
		{input: "identifier", wantErr: false},
	}
	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			err := ValidateReservedPropertyNameIgnoringCase(tt.input)
			if tt.wantErr {
				require.EqualError(t, err, fmt.Sprintf("'%s' is a reserved property name", tt.input))
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestValidateReservedPropertyNameSuffix(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{name: "ok plain", input: "foo", wantErr: false},
		{name: "ok suffix-like but different", input: "searchable", wantErr: false},
		{name: "ok ends with underscore", input: "foo_", wantErr: false},
		{name: "reject _searchable", input: "foo_searchable", wantErr: true},
		{name: "reject _rangeable", input: "foo_rangeable", wantErr: true},
		{name: "reject _temp", input: "foo_temp", wantErr: true},
		{name: "reject __meta_count", input: "foo__meta_count", wantErr: true},
		{name: "reject _propertyLength", input: "foo_propertyLength", wantErr: true},
		{name: "reject _nullState", input: "foo_nullState", wantErr: true},
		{name: "reject when suffix is the whole prefix of name", input: "bar_temp", wantErr: true},
		{name: "reject name equal to suffix only", input: "_temp", wantErr: true},
		{name: "ok suffix mid-name", input: "foo_rangeable_bar", wantErr: false},
		{name: "ok mixed-case suffix mid-name", input: "foo_NullStateOf", wantErr: false},

		// "foo_Rangeable" and "foo_rangeable" share a bucket directory on a
		// case-insensitive filesystem.
		{name: "reject upper _searchable", input: "foo_SEARCHABLE", wantErr: true},
		{name: "reject upper _rangeable", input: "foo_RANGEABLE", wantErr: true},
		{name: "reject upper _temp", input: "foo_TEMP", wantErr: true},
		{name: "reject upper __meta_count", input: "foo__META_COUNT", wantErr: true},
		{name: "reject upper _propertyLength", input: "foo_PROPERTYLENGTH", wantErr: true},
		{name: "reject upper _nullState", input: "foo_NULLSTATE", wantErr: true},
		{name: "reject mixed _searchable", input: "foo_Searchable", wantErr: true},
		{name: "reject mixed _rangeable", input: "foo_Rangeable", wantErr: true},
		{name: "reject mixed _temp", input: "foo_tEmp", wantErr: true},
		{name: "reject mixed __meta_count", input: "foo__Meta_Count", wantErr: true},
		{name: "reject mixed _propertyLength", input: "foo_PropertyLength", wantErr: true},
		{name: "reject mixed _nullState", input: "foo_NullState", wantErr: true},
		{name: "reject lower _propertyLength", input: "foo_propertylength", wantErr: true},
		{name: "reject lower _nullState", input: "foo_nullstate", wantErr: true},
		{name: "reject mixed-case sidecar shape", input: "a__Reindex_2", wantErr: true},

		// A migration on property "a" works in directories called
		// "property_a__<strategy>_<role>_<gen>". A property whose own main
		// bucket has that shape would share the directory.
		{name: "reject sidecar shape", input: "a__reindex", wantErr: true},
		{name: "reject sidecar shape with generation tail", input: "a__reindex_2", wantErr: true},
		{name: "reject sidecar shape with multi-word strategy", input: "a__foo_reindex", wantErr: true},
		{name: "reject real derived name", input: "title__enable_filterable_ingest_3", wantErr: true},
		{name: "reject map role word", input: "a__blockmax_map_1", wantErr: true},
		{name: "reject backup role word", input: "a__roaringset_backup", wantErr: true},
		{name: "reject mixed-case role word", input: "title__enable_filterable_Ingest_3", wantErr: true},
		{name: "reject upper role word", input: "a__REINDEX", wantErr: true},
		{name: "reject mixed-case map role word", input: "a__blockmax_Map_1", wantErr: true},
		{name: "reject mixed-case backup role word", input: "a__roaringset_Backup", wantErr: true},
		{name: "ok mixed-case role word not in trailing position", input: "a__Reindex_foo", wantErr: false},
		{name: "ok role word without the double underscore", input: "myreindex", wantErr: false},
		{name: "ok role word as a plain suffix", input: "a_reindex", wantErr: false},
		{name: "ok double underscore without a role word", input: "a__foo", wantErr: false},
		{name: "reject displaced-bucket suffix", input: "foo___del", wantErr: true},
		{name: "reject mixed-case displaced-bucket suffix", input: "Foo___DEL", wantErr: true},
		{name: "reject displaced-bucket suffix on the searchable base", input: "foo_searchable___del", wantErr: true},
		{name: "ok displaced-bucket text in the middle", input: "foo___delta", wantErr: false},
		{name: "ok del without the underscores", input: "foo_del", wantErr: false},
		{name: "ok role word not in trailing position", input: "a__reindex_foo", wantErr: false},
		{name: "ok non-numeric tail after the role word", input: "a__reindex_v2", wantErr: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateReservedPropertyNameSuffix(tt.input)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestReservedSuffixCollision(t *testing.T) {
	tests := []struct {
		name     string
		newName  string
		existing []string
		want     string
		wantOK   bool
	}{
		{name: "no existing", newName: "foo"},
		{name: "unrelated", newName: "foo", existing: []string{"bar", "foo2", "foo_x"}},
		{name: "legacy searchable", newName: "foo", existing: []string{"bar", "foo_searchable"}, want: "foo_searchable", wantOK: true},
		{name: "legacy mixed-case searchable", newName: "foo", existing: []string{"foo_Searchable"}, want: "foo_Searchable", wantOK: true},
		{name: "legacy nullState", newName: "foo", existing: []string{"foo_nullState"}, want: "foo_nullState", wantOK: true},
		{name: "legacy meta count", newName: "foo", existing: []string{"foo__meta_count"}, want: "foo__meta_count", wantOK: true},
		{name: "case-different base", newName: "Foo", existing: []string{"foo_searchable"}, want: "foo_searchable", wantOK: true},
		{name: "legacy sidecar shape", newName: "title", existing: []string{"title__enable_filterable_ingest_3"}, want: "title__enable_filterable_ingest_3", wantOK: true},
		{name: "legacy mixed-case sidecar shape", newName: "title", existing: []string{"Title__Reindex"}, want: "Title__Reindex", wantOK: true},
		{name: "sidecar of a name with a double underscore", newName: "a__b", existing: []string{"a__b__enable_filterable_ingest_3"}, want: "a__b__enable_filterable_ingest_3", wantOK: true},
		{name: "sidecar of the searchable bucket", newName: "title", existing: []string{"title_searchable__blockmax_reindex_3"}, want: "title_searchable__blockmax_reindex_3", wantOK: true},
		{name: "sidecar of the rangeable bucket", newName: "title", existing: []string{"title_rangeable__build_backup"}, want: "title_rangeable__build_backup", wantOK: true},
		{name: "replaced main bucket", newName: "title", existing: []string{"title___del"}, want: "title___del", wantOK: true},
		{name: "replaced searchable bucket", newName: "title", existing: []string{"title_searchable___del"}, want: "title_searchable___del", wantOK: true},
		{name: "mixed-case searchable sidecar", newName: "Title", existing: []string{"TITLE_Searchable__Blockmax_Reindex_3"}, want: "TITLE_Searchable__Blockmax_Reindex_3", wantOK: true},
		{name: "searchable sidecar without role word", newName: "title", existing: []string{"title_searchable__notarole"}},
		{name: "rangeable sidecar of another base", newName: "title", existing: []string{"other_rangeable__x_reindex"}},
		{name: "double underscore name is not a sidecar of its prefix", newName: "a", existing: []string{"a__b"}},
		{name: "replaced bucket of another base", newName: "title", existing: []string{"titles___del"}},
		{name: "sidecar of another base", newName: "other", existing: []string{"title__reindex"}},
		{name: "double underscore without role word", newName: "a", existing: []string{"a__foo"}},
		{name: "suffix of a different base", newName: "foo", existing: []string{"foobar_searchable"}},
		{name: "new name is the suffixed one", newName: "foo_searchable", existing: []string{"foo"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ReservedSuffixCollision(tt.newName, tt.existing)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCaseVariantConflict(t *testing.T) {
	tests := []struct {
		name     string
		existing []string
		incoming []string
		wantErr  string
	}{
		{name: "nothing incoming", existing: []string{"a"}},
		{name: "distinct names", existing: []string{"abc"}, incoming: []string{"abd", "xyz"}},
		{name: "exact existing name", existing: []string{"fooBar"}, incoming: []string{"fooBar"}},
		{name: "repeated exact name", incoming: []string{"abc", "abc"}},
		{name: "variant of existing", existing: []string{"fooBar"}, incoming: []string{"foobar"}, wantErr: `differs only in letter case from existing property "fooBar"`},
		{name: "variant of existing after a valid name", existing: []string{"fooBar"}, incoming: []string{"ok", "FOOBAR"}, wantErr: `existing property "fooBar"`},
		{name: "variants in one request", incoming: []string{"abc", "aBc"}, wantErr: `differs only in letter case from property "abc" in the same request`},
		{name: "dual-name class, last-listed", existing: []string{"bazQux", "bazqux"}, incoming: []string{"bazqux"}},
		{name: "dual-name class, first-listed", existing: []string{"bazQux", "bazqux"}, incoming: []string{"bazQux"}, wantErr: `class holds case variants "bazQux" and "bazqux"; only "bazqux" can be updated`},
		{name: "dual-name class, third spelling", existing: []string{"bazQux", "bazqux"}, incoming: []string{"BAZQUX"}, wantErr: `existing property "bazqux"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CaseVariantConflict("Cls", tt.existing, tt.incoming)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
			assert.ErrorContains(t, err, `class "Cls": conflict for property`)
			assert.ErrorContains(t, err, "already in use or provided multiple times")
		})
	}
}

func TestReservedSuffixCandidates(t *testing.T) {
	tests := []struct {
		name     string
		existing []string
		want     []string
	}{
		{name: "none", existing: nil, want: nil},
		{name: "ordinary names", existing: []string{"title", "body", "a_b", "searchable"}, want: nil},
		{name: "reserved suffixes", existing: []string{"title", "foo_searchable", "bar_RANGEABLE", "x_nullState"}, want: []string{"foo_searchable", "bar_RANGEABLE", "x_nullState"}},
		{name: "double underscore shapes", existing: []string{"a__b", "t___del", "T___DEL", "plain"}, want: []string{"a__b", "t___del", "T___DEL"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ReservedSuffixCandidates(tt.existing))
		})
	}

	t.Run("candidates give the same answer as the full list", func(t *testing.T) {
		existing := []string{"title", "foo_Searchable", "a__b", "title___del", "body", "x_searchable__reindex"}
		candidates := ReservedSuffixCandidates(existing)
		for _, name := range []string{"foo", "title", "a", "x", "body", "other"} {
			wantName, wantOK := ReservedSuffixCollision(name, existing)
			gotName, gotOK := ReservedSuffixCollision(name, candidates)
			assert.Equal(t, wantOK, gotOK, name)
			assert.Equal(t, wantName, gotName, name)
		}
	})
}

// Checking many new names against a class with many ordinary names must not
// allocate per pair: the check runs under the auto-schema mutex.
func TestReservedSuffixCollision_DoesNotAllocatePerPair(t *testing.T) {
	existing := make([]string, 2000)
	for i := range existing {
		existing[i] = fmt.Sprintf("someReasonablyLongPropertyName%d", i)
	}
	newNames := make([]string, 200)
	for i := range newNames {
		newNames[i] = fmt.Sprintf("fresh%d", i)
	}

	check := func(list []string) float64 {
		return testing.AllocsPerRun(5, func() {
			for _, n := range newNames {
				if _, ok := ReservedSuffixCollision(n, list); ok {
					t.Fatal("unexpected collision")
				}
			}
		})
	}
	candidates := ReservedSuffixCandidates(existing)
	assert.Empty(t, candidates)
	assert.Zero(t, check(candidates), "per-name check over the reduced list")
	assert.LessOrEqual(t, testing.AllocsPerRun(5, func() { _ = ReservedSuffixCandidates(existing) }),
		float64(len(existing)), "reducing is linear in the existing names")
}

func TestValidateTenantName(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		expectedErr string
	}{
		{
			name:        "valid tenant name",
			input:       "ValidTenantName123",
			expectedErr: "",
		},
		{
			name:        "valid tenant name with hyphen",
			input:       "Valid-Tenant-Name",
			expectedErr: "",
		},
		{
			name:        "valid tenant name with underscore",
			input:       "Valid_Tenant_Name",
			expectedErr: "",
		},
		{
			name:        "empty tenant name",
			input:       "",
			expectedErr: "empty tenant name",
		},
		{
			name:        "invalid tenant name with space",
			input:       "Invalid Tenant Name",
			expectedErr: " 'Invalid Tenant Name' is not a valid tenant name. should only contain alphanumeric characters (a-z, A-Z, 0-9), underscore (_), and hyphen (-), with a length between 1 and 64 characters",
		},
		{
			name:        "invalid tenant name with special character",
			input:       "InvalidTenantName!",
			expectedErr: " 'InvalidTenantName!' is not a valid tenant name. should only contain alphanumeric characters (a-z, A-Z, 0-9), underscore (_), and hyphen (-), with a length between 1 and 64 characters",
		},
		{
			name:        "tenant name too long",
			input:       "ThisTenantNameIsWayTooLongAndShouldNotBeValidBecauseItExceedsTheMaximumAllowedLength",
			expectedErr: " 'ThisTenantNameIsWayTooLongAndShouldNotBeValidBecauseItExceedsTheMaximumAllowedLength' is not a valid tenant name. should only contain alphanumeric characters (a-z, A-Z, 0-9), underscore (_), and hyphen (-), with a length between 1 and 64 characters",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTenantName(tt.input)
			if tt.expectedErr != "" {
				assert.Error(t, err)
				assert.Equal(t, tt.expectedErr, err.Error())
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateClassNameIncludesRegex(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		expectedErr string
	}{
		{
			name:        "valid class name",
			input:       "ValidClassName",
			expectedErr: "",
		},
		{
			name:        "valid class name",
			input:       "*",
			expectedErr: "",
		},
		{
			name:        "valid class name with regex pattern",
			input:       "ValidClassName.*",
			expectedErr: "",
		},
		{
			name:        "invalid class name with special character",
			input:       "InvalidClassName!",
			expectedErr: "not a valid class name",
		},
		{
			name:        "invalid class name with space",
			input:       "Invalid ClassName",
			expectedErr: "not a valid class name",
		},
		{
			name:        "invalid class name with spaces",
			input:       "InvalidClassName WithSpaces",
			expectedErr: "not a valid class name",
		},
		{
			name:        "class name too long",
			input:       "ThisClassNameHasExactly256Characters_MaximumAllowed____________________qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890_qwertyuiopasdfghjklzxcvbnm1234567890A",
			expectedErr: "not a valid class name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ValidateClassNameIncludesRegex(tt.input)
			if tt.expectedErr != "" {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidateTenantNameIncludesRegex(t *testing.T) {
	tests := []struct {
		name        string
		input       string
		expectedErr string
	}{
		{
			name:        "valid tenant name",
			input:       "ValidTenantName",
			expectedErr: "",
		},
		{
			name:        "valid tenant name",
			input:       "*",
			expectedErr: "",
		},
		{
			name:        "valid tenant name with hyphen",
			input:       "Valid-Tenant-Name",
			expectedErr: "",
		},
		{
			name:        "valid tenant name with underscore",
			input:       "Valid_Tenant_Name",
			expectedErr: "",
		},
		{
			name:        "empty tenant name",
			input:       "",
			expectedErr: "empty tenant name",
		},
		{
			name:        "invalid tenant name with space",
			input:       "Invalid Tenant Name",
			expectedErr: "not a valid tenant name",
		},
		{
			name:        "invalid tenant name with special character",
			input:       "InvalidTenantName!",
			expectedErr: "not a valid tenant name",
		},
		{
			name:        "tenant name too long",
			input:       "ThisTenantNameIsWayTooLongAndShouldNotBeValidBecauseItExceedsTheMaximumAllowedLength",
			expectedErr: "not a valid tenant name",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTenantNameIncludesRegex(tt.input)
			if tt.expectedErr != "" {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tt.expectedErr)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// TestValidateClassName_RejectsNamespaceSeparator locks in the invariant that
// plain class names must not contain NamespaceSeparator (":"). This is the
// *contract* the namespaces startup guard depends on to distinguish
// namespace-qualified classes from plain ones. If ClassNameRegexCore is ever
// loosened to accept ":", this test will start passing for qualified names
// and must be updated together with the consumers of NamespaceSeparator.
func TestValidateClassName_RejectsNamespaceSeparator(t *testing.T) {
	cases := []string{
		"Foo" + NamespaceSeparator + "Bar",
		NamespaceSeparator + "Movie",
		"Movie" + NamespaceSeparator,
		"a" + NamespaceSeparator + "b",
		"Namespace" + NamespaceSeparator + "Movie",
	}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ValidateClassName(name)
			assert.Error(t, err, "class name %q containing NamespaceSeparator must be rejected", name)
		})
	}
}

// TestValidateTenantName_RejectsNamespaceSeparator locks in that tenant (shard)
// names reject NamespaceSeparator (":"). RBAC's GlobalCallerWidens treats any ":"
// in a resource path as a namespace prefix, which is only sound while the tenant
// segment stays ":"-free. If ShardNameRegexCore is loosened to accept ":", this
// fails and the consumers of NamespaceSeparator must be revisited.
func TestValidateTenantName_RejectsNamespaceSeparator(t *testing.T) {
	cases := []string{
		"tenant" + NamespaceSeparator + "x",
		NamespaceSeparator + "tenant",
		"tenant" + NamespaceSeparator,
		"a" + NamespaceSeparator + "b",
		"customer1" + NamespaceSeparator + "shard1",
	}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Error(t, ValidateTenantName(name),
				"tenant name %q containing NamespaceSeparator must be rejected", name)
			assert.Error(t, ValidateTenantNameIncludesRegex(name),
				"tenant pattern %q containing NamespaceSeparator must be rejected", name)
		})
	}
}

// namespaceNameProperties lists what every namespace name that
// ValidateNamespaceNameSyntax accepts must have.
var namespaceNameProperties = []struct {
	name  string
	holds func(ns string) bool
}{
	// rewritePolicy and qualifyResourceForCreate splice the namespace into a
	// policy pattern that KeyMatch5 compiles as a regex.
	{"no regex metacharacter", func(ns string) bool { return regexp.QuoteMeta(ns) == ns }},
	// rewritePolicy checks a segment's owner with HasPrefix on "<ns>:".
	// NamespaceFromQualified cuts a name at its first ':'.
	{"no namespace separator", func(ns string) bool { return !strings.Contains(ns, NamespaceSeparator) }},
	// anyNamespacePattern matches a namespace as a run of bytes other than '/'
	// and ':'. Index.path joins the qualified class name into a directory path.
	{"no slash", func(ns string) bool { return !strings.Contains(ns, "/") }},
	// indexID lowercases the qualified class name to name its data directory, so
	// a namespace strings.ToLower changes shares that directory with another.
	{"lowercase", func(ns string) bool { return strings.ToLower(ns) == ns }},
}

// TestValidateNamespaceNameSyntax_EveryByte puts every byte at each position of
// a minimum-length name, and each name ValidateNamespaceNameSyntax accepts must
// have every property in namespaceNameProperties.
func TestValidateNamespaceNameSyntax_EveryByte(t *testing.T) {
	base := strings.Repeat("a", NamespaceMinLength)
	for pos := range len(base) {
		accepted := 0
		for b := range 256 {
			ns := base[:pos] + string([]byte{byte(b)}) + base[pos+1:]
			if ValidateNamespaceNameSyntax(ns) != nil {
				continue
			}
			accepted++
			for _, p := range namespaceNameProperties {
				assert.True(t, p.holds(ns), "accepted namespace %q breaks %q", ns, p.name)
			}
		}
		// With no name accepted at a position, the loop above asserts nothing for it.
		require.NotZero(t, accepted, "no namespace accepted with a byte at position %d", pos)
	}
}

// TestNamespaceNameRegexCore_EveryMatchableRune checks each rune a node of
// NamespaceNameRegexCore can match. It catches a loosening whose names
// TestValidateNamespaceNameSyntax_EveryByte never builds, such as a suffix group.
func TestNamespaceNameRegexCore_EveryMatchableRune(t *testing.T) {
	re, err := syntax.Parse(NamespaceNameRegexCore, syntax.Perl)
	require.NoError(t, err)
	holdsAll := func(node *syntax.Regexp, c rune) bool {
		for _, p := range namespaceNameProperties {
			if !p.holds(string(c)) {
				t.Errorf("%s can match %q, which breaks %q", node, c, p.name)
				return false
			}
		}
		return true
	}
	var walk func(node *syntax.Regexp)
	walk = func(node *syntax.Regexp) {
		if node.Flags&syntax.FoldCase != 0 {
			t.Errorf("%s folds case, which breaks %q", node, "lowercase")
		}
		switch node.Op {
		case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
			t.Errorf("%s matches any character", node)
		case syntax.OpLiteral:
			for _, c := range node.Rune {
				holdsAll(node, c)
			}
		case syntax.OpCharClass:
			for i := 0; i+1 < len(node.Rune); i += 2 {
				for c := node.Rune[i]; c <= node.Rune[i+1]; c++ {
					if !holdsAll(node, c) {
						break
					}
				}
			}
		default:
			// The other ops match no rune themselves; the loop below walks their subs.
		}
		for _, sub := range node.Sub {
			walk(sub)
		}
	}
	walk(re)
}

// TestIndexNameRegexCore covers what IndexNameRegexCore accepts and rejects:
// plain class names, "<namespace>:<class>" with a 3-36 char namespace, and
// the boundary cases (hyphen edges, leading/trailing ":", more than one ":",
// out-of-range namespace lengths).
func TestIndexNameRegexCore(t *testing.T) {
	re := regexp.MustCompile(`^` + IndexNameRegexCore + `$`)

	maxNs := strings.Repeat("a", NamespaceMaxLength)
	tooLongNs := strings.Repeat("a", NamespaceMaxLength+1)
	tooShortNs := strings.Repeat("a", NamespaceMinLength-1)

	accept := []string{
		"Movies",
		"customer1:Movies",
		"tenant-a:My_Class",
		"abc:Movies",
		maxNs + ":Movies",
		"a-b-c:Movies",
		"123:Movies",
	}
	for _, name := range accept {
		t.Run("accept/"+name, func(t *testing.T) {
			assert.True(t, re.MatchString(name), "expected %q to match", name)
		})
	}

	reject := []string{
		":Movies",
		"customer:",
		"customer:1Movies",
		"-abc:Movies",
		"abc-:Movies",
		"Customer:Movies",
		tooShortNs + ":Movies",
		tooLongNs + ":Movies",
		"a:b:Movies", // more than one ":" — no character class in the pattern accepts ":"
		"customer/Movies",
		"customer:Movies/extra",
		"customer:movies",
		"",
	}
	for _, name := range reject {
		t.Run("reject/"+name, func(t *testing.T) {
			assert.False(t, re.MatchString(name), "expected %q to be rejected", name)
		})
	}
}

// TestValidateQualifiedClassName covers the post-resolver validator used by
// the filter parser: plain class names continue to validate, qualified
// "<namespace>:<Class>" names are accepted, and malformed qualified names
// (uppercase namespace, lowercase class, empty parts, oversized namespace,
// double-prefix, hyphen edges) are rejected. The function returns the input
// name unchanged on success — qualification is preserved for downstream
// schema lookups.
func TestValidateQualifiedClassName(t *testing.T) {
	minNs := strings.Repeat("a", NamespaceMinLength)
	maxNs := strings.Repeat("a", NamespaceMaxLength)
	tooShortNs := strings.Repeat("a", NamespaceMinLength-1)
	tooLongNs := strings.Repeat("a", NamespaceMaxLength+1)

	accept := []string{
		"Movies",
		"M",
		"customer1:Movies",
		"abc:M",
		"cust--er:Movies", // consecutive hyphens are allowed in the namespace interior
		"tenant-a:My_Class",
		minNs + ":Movies",
		maxNs + ":Movies",
	}
	for _, name := range accept {
		t.Run("accept/"+name, func(t *testing.T) {
			got, err := ValidateQualifiedClassName(name)
			assert.NoError(t, err)
			assert.Equal(t, ClassName(name), got, "qualified name must be returned unchanged")
		})
	}

	reject := []string{
		"",
		":Movies",
		"customer1:",
		"cust:movies",  // lowercase class
		"Cust:Movies",  // uppercase namespace
		"-cust:Movies", // leading hyphen on namespace
		"cust-:Movies", // trailing hyphen on namespace
		tooShortNs + ":Movies",
		tooLongNs + ":Movies",
		"a:b:Movies",          // double-prefix — only one ":" is allowed
		"customer:1Movies",    // class portion must start with [A-Z_]
		"customer:Movies/bad", // class portion has invalid character
		strings.Repeat("a", NamespaceMaxLength+1+ClassNameMaxLength+1), // exceeds combined cap
	}
	for _, name := range reject {
		t.Run("reject/"+name, func(t *testing.T) {
			_, err := ValidateQualifiedClassName(name)
			assert.Error(t, err, "expected %q to be rejected", name)
		})
	}
}

func TestValidateTargetVectorName(t *testing.T) {
	tests := []struct {
		name         string
		targetVector string
		valid        bool
	}{
		{name: "path traversal", targetVector: "../../../../../../tmp/x"},
		{name: "slash", targetVector: "a/b"},
		{name: "backslash", targetVector: `a\b`},
		{name: "dot dot", targetVector: ".."},
		{name: "dot", targetVector: "a.b"},
		{name: "NUL", targetVector: "a\x00b"},
		{name: "trailing newline", targetVector: "abc\n"},
		{name: "leading digit", targetVector: "1vec"},
		{name: "dash", targetVector: "my-vec"},
		{name: "space", targetVector: "my vec"},
		{name: "non-ASCII letter", targetVector: "vék"},
		{name: "empty", targetVector: ""},
		{name: "over max length", targetVector: "a" + strings.Repeat("b", TargetVectorNameMaxLength)},
		{name: "single underscore", targetVector: "_", valid: true},
		{name: "single letter", targetVector: "a", valid: true},
		{name: "mixed", targetVector: "Vec_2", valid: true},
		{name: "max length", targetVector: "a" + strings.Repeat("b", TargetVectorNameMaxLength-1), valid: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTargetVectorName(tt.targetVector)
			if tt.valid {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, "target vector name")
		})
	}
}

func TestValidateTargetVectorNameMessages(t *testing.T) {
	tooLong := strings.Repeat("a", TargetVectorNameMaxLength+1)
	err := ValidateTargetVectorName(tooLong)
	assert.EqualError(t, err, "class.VectorConfig target vector name \""+tooLong+"\" is not valid. "+
		"Target vector name should not be longer than 230 characters.")

	err = ValidateTargetVectorName("my-vec")
	assert.EqualError(t, err, "class.VectorConfig target vector name \"my-vec\" is not valid, "+
		"in Weaviate target vector names are restricted to valid GraphQL names, "+
		"which must be “/[_A-Za-z][_0-9A-Za-z]{0,229}/”.")
}

func TestTargetVectorNameForLog(t *testing.T) {
	assert.Equal(t, "vec", TargetVectorNameForLog("vec"))
	long := strings.Repeat("a", 10_000)
	got := TargetVectorNameForLog(long)
	assert.Equal(t, long[:maxLoggedTargetVectorNameLen]+"...", got)
}

func TestValidateTargetVectorVectorizer(t *testing.T) {
	tests := []struct {
		name       string
		vectorizer any
		wantErr    string
	}{
		{name: "one module", vectorizer: map[string]interface{}{"text2vec-openai": map[string]interface{}{}}},
		{name: "two modules", vectorizer: map[string]interface{}{"text2vec-openai": map[string]interface{}{}, "none": map[string]interface{}{}}, wantErr: "must consist only 1 configuration"},
		{name: "no module", vectorizer: map[string]interface{}{}, wantErr: "must consist only 1 configuration"},
		{name: "not an object", vectorizer: "text2vec-openai", wantErr: "must be an object"},
		{name: "nil", vectorizer: nil, wantErr: "must be an object"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateTargetVectorVectorizer(tt.vectorizer)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}
