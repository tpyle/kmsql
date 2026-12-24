package kmsql

import (
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"github.com/tpyle/kmsql/kube"
)

// system gives access to the pod's environment.
type system struct {
	hostname func() (string, error)
	readFile func(name string) ([]byte, error)
	getenv   func(key string) string
}

func realSystem() system {
	return system{hostname: os.Hostname, readFile: os.ReadFile, getenv: os.Getenv}
}

// resolvConfFile is where the pod's DNS configuration lives.
const resolvConfFile = "/etc/resolv.conf"

// defaultClusterDomain is the DNS domain of a cluster unless configured
// otherwise.
const defaultClusterDomain = "cluster.local"

// identity describes the pod a node runs in.
type identity struct {
	pod         string
	statefulSet string
	ordinal     int
	namespace   string
	domain      string
}

// ErrNotStatefulSetPod is returned by Open when the pod name does not have
// the form <statefulset>-<ordinal>.
var ErrNotStatefulSetPod = errors.New("kmsql: not a StatefulSet pod name")

// parsePodName splits a StatefulSet pod name such as "app-2" into the
// StatefulSet name and the ordinal.
func parsePodName(name string) (statefulSet string, ordinal int, err error) {
	bad := fmt.Errorf("%w: %q (expected <statefulset>-<ordinal>)", ErrNotStatefulSetPod, name)
	i := strings.LastIndexByte(name, '-')
	if i <= 0 || i == len(name)-1 {
		return "", 0, bad
	}
	digits := name[i+1:]
	for _, r := range digits {
		if r < '0' || r > '9' {
			return "", 0, bad
		}
	}
	ordinal, err = strconv.Atoi(digits)
	if err != nil {
		return "", 0, bad
	}
	return name[:i], ordinal, nil
}

// clusterDomainFromResolvConf extracts the cluster DNS domain from the
// contents of a pod's resolv.conf. Kubernetes puts "svc.<domain>" into the
// search path. It returns an empty string when no such entry exists.
func clusterDomainFromResolvConf(content string) string {
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "search" {
			continue
		}
		for _, entry := range fields[1:] {
			if rest, ok := strings.CutPrefix(entry, "svc."); ok {
				if domain := strings.TrimSuffix(rest, "."); domain != "" {
					return domain
				}
			}
		}
	}
	return ""
}

// resolveIdentity determines the pod's identity from the configuration and,
// for anything not configured, from the environment.
func resolveIdentity(cfg *config) (identity, error) {
	sys := cfg.sys
	id := identity{pod: cfg.podName, namespace: cfg.namespace, statefulSet: cfg.statefulSet, domain: cfg.clusterDomain}

	if id.pod == "" {
		id.pod = sys.getenv("POD_NAME")
	}
	if id.pod == "" {
		host, err := sys.hostname()
		if err != nil {
			return id, fmt.Errorf("kmsql: cannot determine the pod name: %w", err)
		}
		id.pod = host
	}
	sts, ordinal, err := parsePodName(id.pod)
	if err != nil {
		return id, err
	}
	id.ordinal = ordinal
	if id.statefulSet == "" {
		id.statefulSet = sts
	}

	if id.namespace == "" {
		id.namespace = sys.getenv("POD_NAMESPACE")
	}
	if id.namespace == "" {
		data, err := sys.readFile(kube.DefaultNamespaceFile)
		if err != nil {
			return id, fmt.Errorf("kmsql: cannot determine the namespace: %w", err)
		}
		id.namespace = strings.TrimSpace(string(data))
	}
	if id.namespace == "" {
		return id, errors.New("kmsql: the namespace is empty")
	}

	if id.domain == "" {
		if data, err := sys.readFile(resolvConfFile); err == nil {
			id.domain = clusterDomainFromResolvConf(string(data))
		}
	}
	if id.domain == "" {
		id.domain = defaultClusterDomain
	}
	return id, nil
}

// serviceHost returns the DNS name of the headless service, which resolves
// to the addresses of all pods.
func (id identity) serviceHost(service string) string {
	return service + "." + id.namespace + ".svc." + id.domain
}

// podHost returns the stable DNS name of a pod of the StatefulSet.
func (id identity) podHost(service string) string {
	return id.pod + "." + id.serviceHost(service)
}

// advertiseAddr returns the address other nodes use to reach this pod.
func (id identity) advertiseAddr(service string, port int) string {
	return net.JoinHostPort(id.podHost(service), strconv.Itoa(port))
}
