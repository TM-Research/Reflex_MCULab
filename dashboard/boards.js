export const kits = {
  "ESP32-C3": ["ESP32-C3", "Espressif ESP32-C3 · USB Serial/JTAG · 4 MB"],
  DFR1172: [
    "ESP32-P4",
    "DFRobot FireBeetle 2 ESP32-P4 AI Vision Board · USB-C / VCC input 5 V · 3.3 V operation · Packing list line 3",
  ],
  "LP-MSP430FR2476": [
    "MSP430FR2476",
    "Texas Instruments MSP430FR2476 LaunchPad Development Kit",
  ],
  EV59F82A: ["AVR64DU32", "Microchip AVR64DU32 Curiosity Nano Evaluation Kit"],
  SC1634: ["Pico 2 WH", "Raspberry Pi Pico 2 WH RP2350"],
  "BB51-EK2700A": ["EFM8BB51", "Silicon Labs EFM8BB51 Explorer Kit"],
  "SIWX917-DK2605A": [
    "SiWx917",
    "Silicon Labs SiWx917 Wi-Fi 6 and Bluetooth LE Development Kit",
  ],
};
export function shortName(c) {
  return kits[c.name]?.[0] ?? (c.name === "IN" + c.channel ? "—" : c.name);
}
export function description(c) {
  return kits[c.name]
    ? kits[c.name][1] + " · " + c.name
    : shortName(c) === "—"
      ? "Unassigned"
      : c.name;
}

export const links = {
  "LP-MSP430FR2476": [
    "Texas Instruments",
    "TI_SERIAL",
    "UART",
    "#b43945",
  ],
  EV59F82A: ["Microchip", "AVR_SERIAL", "USB", "#2b648a"],
  SC1634: ["Raspberry Pi · RP2350", "PICO_SERIAL", "USB", "#178164"],
  "BB51-EK2700A": ["Silicon Labs", "BB51_SERIAL", "FTDI", "#464a58"],
  "SIWX917-DK2605A": ["Silicon Labs", "SI917_SERIAL", "FTDI", "#424961"],
  "ESP32-C3": ["Espressif", "C3_SERIAL", "USB", "#285492"],
};
export function serialLink(name, ports) {
  const config = links[name];
  if (!config || !ports) return null;
  return ports.find(
    (p) =>
      p.serial_number?.toLowerCase() === config[1].toLowerCase() &&
      (config[2] !== "UART" ||
        /Application UART|:1\.2/.test(p.description + " " + p.hwid)),
  );
}
