package metrics

import "testing"

// internal/metrics: two servers in one process must not collide
func TestRegistriesAreIndependent(t *testing.T) {
	a, b := New(), New() // would panic on the default registry
	a.rejections.WithLabelValues("session_busy").Inc()
	if v, _ := b.Value("magnetar_admission_rejections_total", map[string]string{"reason": "session_busy"}); v != 0 {
		t.Fatalf("registries share state: %v", v)
	}
}

