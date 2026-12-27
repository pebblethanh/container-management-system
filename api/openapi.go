// Package api holds the public API's specification.
package api

import _ "embed" // for OpenAPI

// OpenAPI is the specification the gateway serves at /openapi.yaml.
//
//go:embed openapi.yaml
var OpenAPI []byte
