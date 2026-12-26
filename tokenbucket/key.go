package tokenbucket

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"strings"
)

// NormalizeIdentifier normaliza un identificador (email, usuario, etc.)
// eliminando espacios extremos y pasando a minúsculas.
func NormalizeIdentifier(id string) string {
	return strings.ToLower(strings.TrimSpace(id))
}

// HashKey genera una clave canónica de longitud fija (64 caracteres hexadecimales,
// SHA-256) codificando cada parte con su longitud en big-endian para evitar colisiones
// por delimitadores y acotar el uso de memoria ante entradas arbitrarias o Unicode.
func HashKey(parts ...string) string {
	h := sha256.New()
	var lenBuf [8]byte
	for _, p := range parts {
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(p)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(p))
	}
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:])
}

// CompositeKey combina una dirección IP y un identificador normalizado en una clave
// canónica SHA-256 de tamaño acotado. Evita que el límite por IP afecte a toda una
// red NAT/CGNAT y dificulta ataques distribuidos contra un único usuario.
func CompositeKey(ip, identifier string) string {
	return HashKey(strings.TrimSpace(ip), NormalizeIdentifier(identifier))
}
