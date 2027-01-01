#include <avr/io.h>
#include <avr/interrupt.h>
#include <util/atomic.h>
#include <util/delay.h>
#define delay_millis(n) _delay_ms(n)
#define interrupts() sei()
#define noInterrupts() cli()
#define bit_set(r,b) ((r)|=_BV(b))
#define bit_clear(r,b) ((r)&=~_BV(b))
#include <api/btools.h>
