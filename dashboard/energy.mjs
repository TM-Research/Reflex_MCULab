// Each row represents one averaged PPK2 window. Older captures only stored Hz.
export function integrate(values, rate, emit) {
  let seconds = 0,
    charge = 0,
    energy = 0;
  let validPower = true;
  const states = new Set();
  for (const [
    current,
    volts,
    power,
    sessionCharge,
    interval,
    relays,
  ] of values) {
    const dt = interval ?? 1 / rate;
    if (!Number.isFinite(dt) || dt <= 0 || !Number.isFinite(current))
      return null;
    states.add(relays ?? "Unknown");
    charge += current * dt;
    validPower &&= Number.isFinite(volts) && Number.isFinite(power);
    if (validPower) energy += power * dt;
    emit?.([
      seconds,
      current,
      volts,
      power,
      sessionCharge,
      dt,
      relays,
      validPower ? energy : null,
    ]);
    seconds += dt;
  }
  if (!seconds) return null;
  return {
    seconds,
    state: states.size === 1 ? [...states][0] : "Relay changes",
    mA: charge / seconds,
    mW: validPower ? energy / seconds : null,
    mJ: validPower ? energy : null,
  };
}

export function traceCSV(data, rate, mode) {
  const rows = [
    "seconds,current_mA,source_setpoint_V,estimated_power_mW,charge_mC,interval_s,relay_commands,cumulative_energy_mJ,mode,mean_current_mA,mean_power_mW,total_energy_mJ",
  ];
  const windows = [];
  const total = integrate(data, rate, (row) => windows.push(row));
  if (!total) throw new Error("Invalid or empty capture");
  for (const row of windows)
    rows.push([...row, mode, total.mA, total.mW, total.mJ].join(","));
  return rows.join("\n");
}
