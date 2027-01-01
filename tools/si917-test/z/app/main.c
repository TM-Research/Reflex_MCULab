#include <zephyr/kernel.h>
#include <zephyr/drivers/uart.h>
#include <zephyr/drivers/gpio.h>
#include <zephyr/sys/reboot.h>
#include <zephyr/sys/byteorder.h>
#include <stdio.h>
#include <string.h>
#include "firmware_upgradation.h"
#include "sl_additional_status.h"

#ifndef LAB_VERSION
#define LAB_VERSION "G"
#endif
static const char identity[]="MCULAB-DK2605A-UART1/" LAB_VERSION;
static const struct device *const port=DEVICE_DT_GET(DT_NODELABEL(ulpuart));
static const struct gpio_dt_spec led=GPIO_DT_SPEC_GET(DT_ALIAS(led0),gpios);
static uint8_t *const image=(uint8_t *)DT_REG_ADDR(DT_NODELABEL(psram));
#define MAX_IMAGE (1024u*1024u)
#define ACTIVE ((const uint8_t *)0x08201000)
K_MSGQ_DEFINE(rxq,1,2048,1);
static uint8_t block[1024] __aligned(4);
static bool blink=true;
static void irq_rx(const struct device *u, void *ctx) {
    uint8_t b;
    while(uart_irq_update(u) && uart_irq_is_pending(u)) {
        if(!uart_irq_rx_ready(u)) break;
        while(uart_fifo_read(u,&b,1)>0) k_msgq_put(&rxq,&b,K_NO_WAIT);
    }
}
static void sendline(const char *s) {
    while(*s) uart_poll_out(port,*s++);
    uart_poll_out(port,'\n');
}
static bool receive(void *dest,size_t n) {
    uint8_t *p=dest;
    int64_t end=k_uptime_get()+2500;
    while(n--) if(k_msgq_get(&rxq,p++,K_MSEC(400)) || k_uptime_get()>end) return false;
    return true;
}
static uint32_t crc(const uint8_t *p,size_t n,uint32_t poly,uint32_t v) {
    while(n--) {
        v^=*p++;
        for(int j=0;j<8;j++) v=(v>>1)^((v&1)?poly:0);
    }
    return v;
}
static uint32_t check(const uint8_t *p,size_t n) {
    return ~crc(p,n,0xedb88320,~0u);
}
static bool valid(uint32_t n,uint32_t expected) {
    if(check(image,n)!=expected || sys_get_le32(image)!=1 ||
       sys_get_le32(image+4)!=0x900d900d || sys_get_le32(image+8)!=n-64 ||
       sys_get_le32(image+16)!=0x201000 || sys_get_le32(image+60)!=0x900d900d ||
       sys_get_le16(image+64)!=0x5aa5 || sys_get_le32(image+68)!=0x08202000) return false;
    uint32_t saved=sys_get_le32(image+20);
    sys_put_le32(0,image+20);
    uint32_t actual=crc(image,n,0xa7557a9b,0);
    sys_put_le32(saved,image+20);
    if(actual!=saved) return false;
    for(uint32_t i=4096;i+21<n;i++)
        if(!memcmp(image+i,identity,21)) return true;
    return false;
}
static void install(uint32_t n) {
    char msg[64];
    memcpy(block,image,64);
    uint32_t status=sl_si91x_fwup_start(block);
    uint32_t pos=64;
    while(!status && pos<n) {
        uint32_t len=MIN(n-pos,sizeof block);
        memcpy(block,image+pos,len);
        status=sl_si91x_fwup_load(block,len);
        pos+=len;
    }
    // Older NWP builds use 0x10003 on the final FWUP chunk (AN1435).
    if((status==SL_STATUS_SI91X_FW_UPDATE_DONE || status==0x10003u) && pos==n) {
        sendline("REBOOT");
        k_sleep(K_MSEC(150));
        sys_reboot(SYS_REBOOT_COLD);
    } else {
        sl_si91x_fwup_abort();
        snprintf(msg,sizeof msg,"UPDATE ERROR %08x at %u",status,pos);
        sendline(msg);
    }
}
static void session(void) {
    uint8_t h[8];
    char msg[48];
    if(!device_is_ready(DEVICE_DT_GET(DT_NODELABEL(memc)))) {sendline("NO PSRAM");return;}
    sendline("READY");
    if(!receive(h,8)) goto reject;
    uint32_t size=sys_get_le32(h), expected=sys_get_le32(h+4);
    if(size<4352 || size>MAX_IMAGE) goto reject;
    sendline("GO");
    for(uint32_t pos=0,seq=0;pos<size;seq++) {
        size_t n=MIN(size-pos,512u);
        if(!receive(h,8) || sys_get_le32(h)!=seq || !receive(block,n) ||
            check(block,n)!=sys_get_le32(h+4)) goto reject;
        memcpy(image+pos,block,n);
        pos+=n;
        snprintf(msg,sizeof msg,"ACK %u",seq);
        sendline(msg);
    }
    if(!valid(size,expected)) goto reject;
    sendline("STAGED");
    if(!receive(h,8) || memcmp(h,"LOAD",4) || sys_get_le32(h+4)!=expected) {
        sendline("DISCARDED"); return;
    }
    if(!device_is_ready(DEVICE_DT_GET(DT_NODELABEL(nwp)))) {sendline("NO NWP");return;}
    if(sys_get_le32(image+20)==sys_get_le32(ACTIVE+20)) {sendline("UNCHANGED");return;}
    sendline("INSTALLING");
    install(size);
    return;
reject:
    sendline("REJECT");
}
static void report(void) {
    char msg[112];
    snprintf(msg,sizeof msg,"%s %08x NWP=%u RAM=%u LED=%u MS=%u",identity,
       sys_get_le32(ACTIVE+20),device_is_ready(DEVICE_DT_GET(DT_NODELABEL(nwp))),
       device_is_ready(DEVICE_DT_GET(DT_NODELABEL(memc))),blink,k_uptime_get_32());
    sendline(msg);
}
int main(void) {
    if(!device_is_ready(port) || uart_irq_callback_user_data_set(port,irq_rx,NULL)) return 1;
    uart_irq_rx_enable(port);
    if(gpio_is_ready_dt(&led)) gpio_pin_configure_dt(&led,GPIO_OUTPUT_INACTIVE);
    char line[40];
    int len=0;
    int64_t next=0;
    report();
    while(1) {
        uint8_t b;
        if(k_uptime_get()>=next) {
            if(blink) gpio_pin_toggle_dt(&led);
            next=k_uptime_get()+500;
        }
        if(k_msgq_get(&rxq,&b,K_MSEC(50))) continue;
        if(b=='\r') continue;
        if(b!='\n') {if(len<sizeof(line)-1)line[len++]=b;continue;}
        line[len]=0; len=0;
        if(!strcmp(line,"INFO")) report();
        if(!strcmp(line,"LED OFF")) {blink=false;gpio_pin_set_dt(&led,0); report();}
        if(!strcmp(line,"LED ON")) {blink=true;report();}
        if(!strcmp(line,"STAGE 1")) session();
    }
}
