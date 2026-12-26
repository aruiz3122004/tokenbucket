package httpmiddleware

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

const defaultIPv6PrefixBits = 64

// IPExtractor extrae la IP del cliente de forma segura.
// Por defecto ignora completamente X-Forwarded-For para evitar spoofing y agrupa
// direcciones IPv6 en prefijos /64 para evitar rotación gratuita de subredes.
// Solo confía en X-Forwarded-For cuando el peer directo (RemoteAddr) pertenece
// a uno de los CIDRs de proxies confiables configurados.
type IPExtractor struct {
	trusted        []netip.Prefix
	ipv6PrefixBits int
}

// NewIPExtractor construye un IPExtractor con la lista opcional de CIDRs de proxies
// confiables (por ejemplo, "10.0.0.0/8", "127.0.0.1/32").
func NewIPExtractor(trustedProxyCIDRs ...string) (*IPExtractor, error) {
	prefixes := make([]netip.Prefix, 0, len(trustedProxyCIDRs))
	for _, cidr := range trustedProxyCIDRs {
		cidr = strings.TrimSpace(cidr)
		if cidr == "" {
			continue
		}
		prefix, err := netip.ParsePrefix(cidr)
		if err != nil {
			return nil, fmt.Errorf("httpmiddleware: invalid trusted proxy CIDR %q: %w", cidr, err)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return &IPExtractor{
		trusted:        prefixes,
		ipv6PrefixBits: defaultIPv6PrefixBits,
	}, nil
}

// WithIPv6PrefixBits configura la longitud de prefijo usada para normalizar direcciones IPv6
// (por defecto 64). Valores fuera del rango [1, 128] se ignoran.
func (e *IPExtractor) WithIPv6PrefixBits(bits int) *IPExtractor {
	if bits >= 1 && bits <= 128 {
		e.ipv6PrefixBits = bits
	}
	return e
}

// Extract devuelve la IP cliente normalizada o el valor de RemoteAddr como respaldo.
// Recorre todas las cabeceras X-Forwarded-For (Values, no Get) en orden inverso para
// evitar bypass cuando un reverse proxy añade una segunda cabecera X-Forwarded-For.
func (e *IPExtractor) Extract(r *http.Request) string {
	remoteAddr, ok := parseRemoteAddr(r.RemoteAddr)
	if len(e.trusted) == 0 || !ok || !e.isTrusted(remoteAddr) {
		if ok {
			return e.normalizeAddr(remoteAddr)
		}
		return strings.TrimSpace(r.RemoteAddr)
	}

	values := r.Header.Values("X-Forwarded-For")
	for vi := len(values) - 1; vi >= 0; vi-- {
		parts := strings.Split(values[vi], ",")
		for i := len(parts) - 1; i >= 0; i-- {
			candidate, err := netip.ParseAddr(strings.TrimSpace(parts[i]))
			if err != nil {
				continue
			}
			candidate = candidate.WithZone("").Unmap()
			if !e.isTrusted(candidate) {
				return e.normalizeAddr(candidate)
			}
		}
	}

	return e.normalizeAddr(remoteAddr)
}

func (e *IPExtractor) isTrusted(addr netip.Addr) bool {
	for _, p := range e.trusted {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

func (e *IPExtractor) normalizeAddr(addr netip.Addr) string {
	addr = addr.WithZone("").Unmap()
	if addr.Is6() && e.ipv6PrefixBits > 0 && e.ipv6PrefixBits < 128 {
		return netip.PrefixFrom(addr, e.ipv6PrefixBits).Masked().String()
	}
	return addr.String()
}

func parseRemoteAddr(remoteAddr string) (netip.Addr, bool) {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(host))
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.WithZone("").Unmap(), true
}
