#include <avr/io.h>
#include <avr/interrupt.h>
#include <util/delay.h>
#include <string.h>
#include "USB/CDC.h"
namespace cdc = USB::CDC;
ISR(USB0_BUSEVENT_vect) { cdc::handling_bus_events(); }
ISR(USB0_TRNCOMPL_vect) { cdc::handling_transaction_events(); }
static void reply(const char* p) {
    while(*p) cdc::write_byte(*p++);
    cdc::write_byte('\n');
    cdc::write_flush();
}
int main() {
    _PROTECTED_WRITE(CLKCTRL_OSCHFCTRLA, CLKCTRL_FRQSEL_20M_gc);
    PORTF.OUTSET=PIN2_bm;
    PORTF.DIRSET=PIN2_bm;
    SYSCFG_VUSBCTRL=SYSCFG_USBVREG_bm;
    _delay_ms(250);
    cdc::start();
    cdc::set_use1200touch(true);
    bool blink=true;
    uint16_t tick=0;
    char cmd[20];
    uint8_t len=0;
    for(;;) {
        _delay_ms(1);
        if (++tick>=1000) tick=0;
        if(blink && tick<250) PORTF.OUTCLR=PIN2_bm;
        else PORTF.OUTSET=PIN2_bm;
        if (!cdc::is_ready() || !cdc::read_available()) continue;
        int c=cdc::read_byte();
        if(c<0 || c=='\r') continue;
        if(c!='\n'){ if(len<sizeof(cmd)-1)cmd[len++]=c; continue; }
        cmd[len]=0;len=0;
        if(!strcmp(cmd,"BOOT")) {
            cli();
            cdc::stop();
            _delay_ms(100);
            *(volatile uint16_t*)(RAMEND-1)=0;
            _PROTECTED_WRITE(RSTCTRL_SWRR,1);
        }
        if(!strcmp(cmd,"LED OFF")) blink=false;
        if(!strcmp(cmd,"LED ON")) blink=true;
        if(cmd[0]) reply(blink?"MCULAB AVR64DU32 B LED=1":"MCULAB AVR64DU32 B LED=0");
    }
}
