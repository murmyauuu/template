package telemetry

import "testing"

func TestSamplerFrom(t *testing.T) {
	for _, name := range []string{
		"always_on", "always_off", "traceidratio",
		"parentbased_always_on", "parentbased_always_off", "parentbased_traceidratio",
	} {
		sampler, err := samplerFrom(name, "0.25")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if sampler == nil {
			t.Fatalf("%s: nil sampler", name)
		}
	}
	if _, err := samplerFrom("traceidratio", "wrong"); err == nil {
		t.Fatal("expected error for non-numeric sampler argument")
	}
	if _, err := samplerFrom("unknown", ""); err == nil {
		t.Fatal("expected error for unsupported sampler")
	}
}

func TestEndpointHelpers(t *testing.T) {
	if got := httpEndpoint("http://collector:4318", "/v1/traces"); got != "http://collector:4318/v1/traces" {
		t.Fatalf("http endpoint = %s", got)
	}
	if got := httpEndpoint("http://collector:4318/", "/v1/metrics"); got != "http://collector:4318/v1/metrics" {
		t.Fatalf("http endpoint = %s", got)
	}
	if got := grpcEndpoint("http://collector:4317"); got != "http://collector:4317" {
		t.Fatalf("grpc endpoint = %s", got)
	}
	if got := grpcEndpoint("collector:4317"); got != "http://collector:4317" {
		t.Fatalf("grpc endpoint = %s", got)
	}
}
