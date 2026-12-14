package periodic

import (
	"encoding/json"
	"testing"
)

func TestOBRouteRejectsAmbiguousJSON(t *testing.T) {
	for _, raw := range []string{
		`{"backend":7,"proxy":99,"PROXY":0}`,
		`{"backend":7,"bac\u212aend":8,"proxy":0}`,
		`{"backend":7,"proxy":99,"proxy":0}`,
		`{"backend":7,"proxy":99,"pr\u006fxy":0}`,
		`{"backend":7,"backend":8,"proxy":0}`,
		`{"backend":7,"proxy":null}`,
		`{"backend":7}`,
	} {
		var r OBRoute
		if json.Unmarshal([]byte(raw), &r) == nil {
			t.Error("ambiguous route accepted", raw)
		}
	}
	var r OBRoute
	if err := json.Unmarshal([]byte(`{"proxy":0,"backend":7}`), &r); err != nil || r != (OBRoute{Backend: 7}) {
		t.Fatal("valid direct route rejected", err)
	}
}
