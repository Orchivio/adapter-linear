//go:build conformance

package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/orchivio/adapter-linear/internal/conformancefake"
)

// init runs only in a build with -tags conformance and ORCHIVIO_CONFORMANCE_FAKE=1:
// it points the adapter at an in-process Linear fake and prints the
// orchivio-conformance target (-target-file) as one JSON line on stdout.
// The published binary is built without the tag and holds no fake.
func init() {
	if os.Getenv("ORCHIVIO_CONFORMANCE_FAKE") != "1" {
		return
	}
	fake := conformancefake.Start()
	for name, value := range map[string]string{
		"LINEAR_API_URL":                    fake.URL,
		"LINEAR_CLIENT_ID":                  "conformance",
		"LINEAR_CLIENT_SECRET_REF":          "env://LINEAR_CONFORMANCE_CLIENT_SECRET",
		"LINEAR_CONFORMANCE_CLIENT_SECRET":  "conformance",
		"LINEAR_WEBHOOK_SECRET_REF":         "env://LINEAR_CONFORMANCE_WEBHOOK_SECRET",
		"LINEAR_CONFORMANCE_WEBHOOK_SECRET": conformancefake.AppWebhookSecret,
	} {
		_ = os.Setenv(name, value)
	}
	secret, body, headers := fake.Webhook()
	appBody, appHeaders := fake.AppWebhook()
	line, _ := json.Marshal(map[string]any{"addr": env("ORCHIVIO_GRPC_ADDR", defaultGRPCAddr), "kind": "tracker",
		"credential": fake.Credential(), "ticket": conformancefake.Ticket, "status": conformancefake.Status, "expectEvent": true,
		"webhookSecret": secret, "webhookBody": body, "webhookHeaders": headers,
		"appWebhookBody": appBody, "appWebhookHeaders": appHeaders})
	fmt.Println(string(line))
}
