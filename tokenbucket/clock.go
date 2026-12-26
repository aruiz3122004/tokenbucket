package tokenbucket

import "time"

// Clock es una interfaz pequeña para inyectar el tiempo y lograr pruebas deterministas.
// El time.Time devuelto conserva el reloj monotónico de Go cuando proviene de time.Now().
type Clock interface {
	Now() time.Time
}

// ClockFunc adapta una función func() time.Time a la interfaz Clock.
type ClockFunc func() time.Time

// Now implementa Clock.
func (f ClockFunc) Now() time.Time {
	return f()
}

// RealClock utiliza time.Now() del sistema operativo.
type RealClock struct{}

// Now implementa Clock devolviendo time.Now().
func (RealClock) Now() time.Time {
	return time.Now()
}
