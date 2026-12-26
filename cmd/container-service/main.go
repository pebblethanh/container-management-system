// Command container-service is a stub until its phase of the build plan.
package main

import (
	"context"

	"github.com/frozenlake208/container-management-system/pkg/service"
)

func main() {
	service.Main("container-service", func(context.Context, *service.App) error { return nil })
}
