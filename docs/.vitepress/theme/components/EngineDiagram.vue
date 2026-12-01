<script setup>
import Icon from './Icon.vue'

// The simple overview for the 2.1 introduction: one engine, as a server or as BeaconDB.
const sources = [
  { icon: 'files', name: 'NetCDF, Zarr, Parquet files' },
  { icon: 'cloud', name: 'S3 buckets' },
  { icon: 'database', name: 'SQL databases' },
  { icon: 'satellite-dish', name: 'Other Beacon servers' },
]

const consumers = [
  { icon: 'notebook-text', name: 'Python and notebooks' },
  { icon: 'terminal', name: 'SQL clients' },
  { icon: 'chart-column', name: 'Dashboards and BI' },
  { icon: 'package', name: 'File exports' },
]
</script>

<template>
  <figure class="sysd">
    <div class="sysd-grid">
      <p class="sysd-cap src">Your data</p>
      <div class="sysd-col src">
        <div v-for="s in sources" :key="s.name" class="sysd-chip">
          <span class="sysd-chip-ico"><Icon :name="s.icon" :size="17" /></span>
          <span class="sysd-chip-txt">{{ s.name }}</span>
        </div>
      </div>

      <div class="sysd-lane in" aria-hidden="true">
        <span class="dot" style="--d: 0s"></span>
        <span class="dot" style="--d: 1.3s"></span>
      </div>

      <div class="sysd-core">
        <div class="sysd-engine">
          <div class="sysd-engine-head">
            <span class="sysd-engine-ico"><Icon name="zap" :size="18" /></span>
            <span class="sysd-engine-name">Beacon</span>
          </div>
          <p class="sysd-engine-sub">Reads your data in place. Answers SQL.</p>

          <div class="sysd-forms">
            <div class="sysd-form">
              <span class="sysd-form-name"><Icon name="server" :size="15" /> Server</span>
              <span class="sysd-form-sub">For many users, over the network</span>
            </div>
            <div class="sysd-form">
              <span class="sysd-form-name">
                <Icon name="package" :size="15" /> BeaconDB <em>beta</em>
              </span>
              <span class="sysd-form-sub">Inside your Python process</span>
            </div>
          </div>
        </div>
      </div>

      <div class="sysd-lane out" aria-hidden="true">
        <span class="dot" style="--d: 0.6s"></span>
        <span class="dot" style="--d: 1.9s"></span>
      </div>

      <p class="sysd-cap dst">Your tools</p>
      <div class="sysd-col dst">
        <div v-for="c in consumers" :key="c.name" class="sysd-chip">
          <span class="sysd-chip-ico"><Icon :name="c.icon" :size="17" /></span>
          <span class="sysd-chip-txt">{{ c.name }}</span>
        </div>
      </div>
    </div>
    <figcaption class="sysd-cap-foot">
      Your data stays where it is. Beacon reads it and answers SQL, as a server or inside Python.
    </figcaption>
  </figure>
</template>

<style scoped>
.sysd {
  margin: 1.5rem 0 0.5rem;
}
.sysd-grid {
  display: grid;
  grid-template-columns: 1fr 40px 1.35fr 40px 1fr;
  grid-template-rows: auto 1fr;
  align-items: stretch;
  gap: 0;
}

/* wide layout: captions in row 1, the three blocks share the height of row 2 */
@media (min-width: 821px) {
  .sysd-cap.src { grid-area: 1 / 1; }
  .sysd-cap.dst { grid-area: 1 / 5; }
  .sysd-col.src { grid-area: 2 / 1; }
  .sysd-lane.in { grid-area: 2 / 2; }
  .sysd-core { grid-area: 2 / 3; }
  .sysd-lane.out { grid-area: 2 / 4; }
  .sysd-col.dst { grid-area: 2 / 5; }
}

.sysd-cap {
  margin: 0 0 0.6rem;
  color: var(--vp-c-text-3);
  font-size: 0.68rem;
  font-weight: 700;
  letter-spacing: 0.09em;
  line-height: 1.4;
  text-transform: uppercase;
}

/* equal rows: chip N on the left lines up with chip N on the right */
.sysd-col { display: grid; grid-auto-rows: 1fr; gap: 0.5rem; }

.sysd-chip {
  display: flex;
  align-items: center;
  gap: 9px;
  padding: 8px 11px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg-soft);
}
.sysd-chip-ico { display: inline-flex; flex: none; color: var(--vp-c-brand-1); }
.sysd-chip-txt { font-size: 13px; font-weight: 600; line-height: 1.3; color: var(--vp-c-text-1); }

/* flow lanes */
.sysd-lane { position: relative; align-self: stretch; min-height: 48px; }
.sysd-lane::before {
  content: "";
  position: absolute;
  top: 50%;
  left: 4px;
  right: 4px;
  height: 2px;
  transform: translateY(-1px);
  background: repeating-linear-gradient(90deg, var(--vp-c-divider) 0 6px, transparent 6px 12px);
}
.sysd-lane .dot {
  position: absolute;
  top: 50%;
  width: 7px;
  height: 7px;
  margin-top: -3.5px;
  border-radius: 50%;
  background: var(--vp-c-brand-1);
  opacity: 0;
  animation: sysd-flow 2.6s linear infinite;
  animation-delay: var(--d, 0s);
}
@keyframes sysd-flow {
  0% { left: 0; opacity: 0; }
  15% { opacity: 1; }
  85% { opacity: 1; }
  100% { left: calc(100% - 7px); opacity: 0; }
}

/* the engine card fills the row, with its content in the middle */
.sysd-core { display: flex; }
.sysd-engine {
  flex: 1;
  display: flex;
  flex-direction: column;
  justify-content: center;
  border: 1px solid color-mix(in srgb, var(--vp-c-brand-1) 45%, var(--vp-c-divider));
  border-radius: 16px;
  background: color-mix(in srgb, var(--vp-c-brand-soft) 45%, var(--vp-c-bg-soft));
  padding: 14px;
  text-align: center;
}
.sysd-engine-head {
  display: flex;
  align-items: center;
  justify-content: center;
  gap: 7px;
}
.sysd-engine-ico { display: inline-flex; color: var(--vp-c-brand-1); }
.sysd-engine-name {
  font-size: 18px;
  font-weight: 800;
  letter-spacing: -0.01em;
  color: var(--vp-c-text-1);
}
.sysd-engine-sub {
  margin: 4px 0 12px;
  font-size: 12.5px;
  line-height: 1.45;
  color: var(--vp-c-text-2);
}

/* the forms of the engine: server, and BeaconDB from 2.1 */
.sysd-forms { display: flex; flex-direction: column; gap: 7px; }
.sysd-form {
  display: flex;
  flex-direction: column;
  gap: 2px;
  padding: 8px 11px;
  border: 1px solid var(--vp-c-divider);
  border-radius: 10px;
  background: var(--vp-c-bg);
  text-align: left;
}
.sysd-form-name {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  font-weight: 700;
  color: var(--vp-c-text-1);
}
.sysd-form-name em {
  padding: 0 6px;
  border-radius: 999px;
  background: color-mix(in srgb, var(--vp-c-yellow-1) 16%, transparent);
  color: var(--vp-c-yellow-1);
  font-size: 9.5px;
  font-style: normal;
  font-weight: 700;
  letter-spacing: 0.05em;
  text-transform: uppercase;
}
.sysd-form-sub { font-size: 11.5px; line-height: 1.35; color: var(--vp-c-text-3); }

.sysd-cap-foot {
  margin: 1.1rem 0 0;
  text-align: center;
  font-size: 12.5px;
  color: var(--vp-c-text-3);
}

@media (prefers-reduced-motion: reduce) {
  .sysd-lane .dot { display: none; }
}

@media (max-width: 820px) {
  .sysd-grid { grid-template-columns: 1fr; grid-template-rows: none; gap: 0.6rem; }
  .sysd-cap { margin-bottom: 0; }
  .sysd-lane { min-height: 30px; }
  .sysd-lane::before {
    left: 50%;
    right: auto;
    top: 4px;
    bottom: 4px;
    height: auto;
    width: 2px;
    transform: translateX(-1px);
    background: repeating-linear-gradient(180deg, var(--vp-c-divider) 0 6px, transparent 6px 12px);
  }
  .sysd-lane .dot { left: 50% !important; margin-left: -3.5px; animation-name: sysd-flow-v; }
  @keyframes sysd-flow-v {
    0% { top: 0; opacity: 0; }
    15% { opacity: 1; }
    85% { opacity: 1; }
    100% { top: calc(100% - 7px); opacity: 0; }
  }
}
</style>
