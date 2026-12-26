package tokenbucket

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidConfig indica que la configuración del limiter es inválida o insegura.
	ErrInvalidConfig = errors.New("tokenbucket: invalid configuration")
	// ErrClosed indica que se intentó usar un limiter o store ya cerrado.
	ErrClosed = errors.New("tokenbucket: limiter is closed")
	// ErrEmptyKey indica que la clave proporcionada está vacía.
	ErrEmptyKey = errors.New("tokenbucket: key must not be empty")
	// ErrKeyTooLong indica que la clave supera la longitud máxima permitida.
	ErrKeyTooLong = errors.New("tokenbucket: key exceeds maximum length")
	// ErrInvalidCost indica que el costo de tokens es menor o igual a cero o supera burst.
	ErrInvalidCost = errors.New("tokenbucket: invalid token cost")
	// ErrStoreFailure indica un error al consultar el store subyacente.
	ErrStoreFailure = errors.New("tokenbucket: store failure")
)

// ConfigError describe un error de validación específico sobre un campo de Config.
// Implementa Unwrap() hacia ErrInvalidConfig para soportar tanto errors.Is como errors.As.
type ConfigError struct {
	Field  string
	Reason string
}

func (e *ConfigError) Error() string {
	return fmt.Sprintf("%s: %s (%s)", ErrInvalidConfig.Error(), e.Field, e.Reason)
}

func (e *ConfigError) Unwrap() error {
	return ErrInvalidConfig
}
