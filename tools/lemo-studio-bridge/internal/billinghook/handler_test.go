package billinghook

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
)

func TestBillingHookSignatureAndAuthorization(t *testing.T) {
	st, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pe, err := pricing.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	secret := "0123456789abcdef0123456789abcdef"
	h := NewHandler(secret, "lemo:", st, pe)

	w, _, err := st.CreateWallet("lemo:")
	if err != nil {
		t.Fatal(err)
	}

	send := func(req AuthorizeRequest, sigOverride string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(req)
		httpReq := httptest.NewRequest(http.MethodPost, "/internal/fastclaw/authorize", bytes.NewReader(body))
		if sigOverride != "" {
			httpReq.Header.Set(SignatureHeader, sigOverride)
		} else {
			httpReq.Header.Set(SignatureHeader, Sign(secret, time.Now().Unix(), body))
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httpReq)
		return rr
	}

	// 1. Bad signature rejected with 401.
	rr := send(AuthorizeRequest{Stage: "turn", Kind: "turn", EndUser: w.FastClawEndUser}, "t=1,v1=deadbeef")
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("got status %d, want 401", rr.Code)
	}

	// 2. Non-studio end user passes through unaffected.
	rr = send(AuthorizeRequest{Stage: "turn", Kind: "turn", EndUser: "other-app:u1"}, "")
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(`"allow":true`)) {
		t.Fatalf("non-studio user should be allowed: %d %s", rr.Code, rr.Body.String())
	}

	// 3. Studio user with 0 credits denied on paid turn.
	rr = send(AuthorizeRequest{Stage: "turn", Kind: "turn", EndUser: w.FastClawEndUser}, "")
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(`"allow":false`)) {
		t.Fatalf("zero-balance user should be denied: %d %s", rr.Code, rr.Body.String())
	}

	// 4. Grant credits -> turn & tool allowed.
	if _, err := st.AdminGrant(w.ID, 10, "test"); err != nil {
		t.Fatal(err)
	}
	rr = send(AuthorizeRequest{Stage: "turn", Kind: "turn", EndUser: w.FastClawEndUser}, "")
	if rr.Code != http.StatusOK || !bytes.Contains(rr.Body.Bytes(), []byte(`"allow":true`)) {
		t.Fatalf("funded user should be allowed: %d %s", rr.Code, rr.Body.String())
	}
}
