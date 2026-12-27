package contracts

import (
	"math"
	"regexp"
	"slices"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
)

var (
	nameRE   = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,62}$`)
	imageRE  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/@-]{0,254}$`)
	envKeyRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	pathRE   = regexp.MustCompile(`^/[^\s#]*$`)

	restartPolicies = []string{"no", "on-failure", "always", "unless-stopped"}
)

const (
	minMemoryMiB = 6 // Docker's own minimum
	maxPorts     = 32
	maxEnv       = 128
)

// Normalize fills in defaults and validates what a user asked for. The gateway
// calls it for a fast answer; container-service calls it again because it does
// not trust its input.
func (s ContainerSpec) Normalize() (ContainerSpec, error) {
	if s.RestartPolicy == "" {
		s.RestartPolicy = "unless-stopped"
	}
	if s.SLATarget == 0 {
		s.SLATarget = 99.5
	}
	s.Ports = slices.Clone(s.Ports)
	for i := range s.Ports {
		if s.Ports[i].Protocol == "" {
			s.Ports[i].Protocol = "tcp"
		}
	}
	return s, validate(s)
}

func validate(s ContainerSpec) error {
	switch {
	case !nameRE.MatchString(s.Name):
		return apperr.Invalid("name", "must be 1-63 lowercase letters, digits, '_', '.' or '-', starting with a letter or digit")
	case !imageRE.MatchString(s.Image):
		return apperr.Invalid("image", "must be an image reference such as nginx:1.27")
	case s.CPUMillis < 10 || s.CPUMillis > math.MaxInt32:
		return apperr.Invalid("cpu_millis", "must be at least 10")
	case s.MemoryMiB < minMemoryMiB || s.MemoryMiB > math.MaxInt32:
		return apperr.Invalid("memory_mib", "must be at least %d", minMemoryMiB)
	case len(s.Ports) > maxPorts:
		return apperr.Invalid("ports", "at most %d ports", maxPorts)
	case len(s.Env) > maxEnv:
		return apperr.Invalid("env", "at most %d variables", maxEnv)
	case !slices.Contains(restartPolicies, s.RestartPolicy):
		return apperr.Invalid("restart_policy", "must be one of %v", restartPolicies)
	case !(s.SLATarget > 0 && s.SLATarget <= 100): // also rejects NaN
		return apperr.Invalid("sla_target", "must be above 0 and at most 100")
	case s.HealthPath != "" && !pathRE.MatchString(s.HealthPath):
		return apperr.Invalid("health_path", "must start with '/'")
	}
	for k := range s.Env {
		if !envKeyRE.MatchString(k) {
			return apperr.Invalid("env", "variable names use letters, digits and '_' and do not start with a digit")
		}
	}
	return validatePorts(s)
}

func validatePorts(s ContainerSpec) error {
	type binding struct {
		port  int
		proto string
	}
	inside, outside, tcp := map[binding]bool{}, map[binding]bool{}, false
	for _, p := range s.Ports {
		in, out := binding{p.Container, p.Protocol}, binding{p.Host, p.Protocol}
		switch {
		case p.Protocol != "tcp" && p.Protocol != "udp":
			return apperr.Invalid("ports", "protocol must be tcp or udp")
		case p.Container < 1 || p.Container > 65535:
			return apperr.Invalid("ports", "container port must be 1-65535")
		case p.Host != 0 && (p.Host < 1024 || p.Host > 65535):
			return apperr.Invalid("ports", "host port must be 0 (any free port) or 1024-65535")
		case inside[in]:
			return apperr.Invalid("ports", "container port %d/%s is listed twice", p.Container, p.Protocol)
		case p.Host != 0 && outside[out]:
			return apperr.Invalid("ports", "host port %d/%s is listed twice", p.Host, p.Protocol)
		}
		inside[in], outside[out] = true, true
		tcp = tcp || p.Protocol == "tcp"
	}
	if s.HealthPath != "" && !tcp {
		return apperr.Invalid("health_path", "needs at least one tcp port to probe")
	}
	return nil
}
