; EFM8BB51 Explorer, one application page. No C startup or interrupts.
.module heartbeat
.area HOME (ABS,CODE)
.org 0
    mov 0x97,#0xde
    mov 0x97,#0xad
    mov 0xa7,#0
    mov 0xa8,#0
    mov 0xd0,#0
    mov 0x81,#0x40
    mov 0xa9,#0x30
    setb 0x94
    orl 0xf2,#0x10
    orl 0xd5,#0x10
    orl 0xa5,#0x10
    orl 0xf1,#0x30
    anl 0xa4,#0xdf
    setb 0x85
    setb 0x84
    mov r6,#0
    mov r7,#0
; UART0 P0.4/5 at 9570 baud with timer 1, timer 0 at 255208 Hz
    orl 0xa4,#0x10
    mov 0xd4,#0
    mov 0xe1,#1
    mov 0xe3,#0x40
    mov 0x88,#0
    mov 0x89,#0x21
    mov 0x8e,#8
    mov 0x8d,#96
    mov 0x8b,#96
    mov 0x98,#0x50
    setb 0x8e
    mov r2,#0
    mov r3,#0
    mov r4,#0
    mov dptr,#msg
next:
    clr 0x8c
    mov 0x8c,#0x9c
    mov 0x8a,#0x4f
    clr 0x8d
    setb 0x8c
    mov a,r3
    movc a,@a+dptr
    jz skiptx
    clr 0x99
    mov 0x99,a
    inc r3
skiptx:
    inc r4
; Count complete 100 ms intervals continuously low on P0.5.
; Require a release after 2 to 6 intervals. Ignore a stuck-low line.
poll:
    jnb 0x85,rxlow
    mov r7,#0
    cjne r6,#2,checkrange
    sjmp enterboot
checkrange:
    jc clearcount
    cjne r6,#7,upper
    sjmp clearcount
upper:
    jc enterboot
clearcount:
    mov r6,#0
rxlow:
    jnb 0x98,wait
    mov a,0x99
    mov r5,a
    cjne a,#13,lf
    sjmp endline
lf:
    cjne a,#10,match
endline:
    cjne r2,#4,restart
enterboot:
    mov 0,#0xa5
    mov 0xef,#0x12
    sjmp .
restart:
    mov r2,#0
    sjmp wait
match:
    mov a,r2
    add a,#10
    movc a,@a+dptr
    cjne a,0x05,bad
    inc r2
    sjmp wait
bad:
    mov r2,#5
wait:
    jnb 0x8d,poll
    mov a,r7
    jz firsttick
    cjne r6,#7,addtick
    sjmp ledphase
addtick:
    inc r6
firsttick:
    mov r7,#1
ledphase:
    cjne r4,#5,second
    clr 0x94
second:
    cjne r4,#10,repeat
    setb 0x94
    mov r4,#0
    mov r3,#0
repeat:
    ljmp next
msg:
    .ascii "BB51 OK"
    .db 13,10,0
    .ascii "BOOT"
    .db 0,0
