# Original music for the new-look film, made here from scratch (no samples, no licence needed).
# python3 music.py [seconds] [end-card second] [out.wav] -> (48 kHz stereo). Warm pad, piano arpeggio, soft bass, light kick and shaker.
# 96 bpm, D major, D - A - Bm - G. Quiet intro, builds through the app scenes, settles on D for the end card.
import sys
import numpy as np
from scipy.signal import fftconvolve, butter, sosfilt

SR = 48000
DUR = float(sys.argv[1]) if len(sys.argv) > 1 else 70.0
BEAT = 60 / 96
BAR = 4 * BEAT
N = int(DUR * SR)
rng = np.random.default_rng(7)

def hz(m):
    return 440.0 * 2 ** ((m - 69) / 12)

# chords as MIDI notes: root (bass), then voicing
CHORDS = [
    (38, [62, 66, 69, 74]),  # D
    (45, [61, 64, 69, 73]),  # A
    (47, [62, 66, 71, 74]),  # Bm
    (43, [62, 67, 71, 74]),  # G
]
END_T = float(sys.argv[2]) if len(sys.argv) > 2 else DUR - 3.0  # end card: back to one long D chord (starts on the next bar line)

L = np.zeros(N)
R = np.zeros(N)

def add(sig, start, pan=0.0, gain=1.0):
    i = int(start * SR)
    if i >= N:
        return
    sig = sig[: N - i] * gain
    L[i : i + len(sig)] += sig * np.sqrt(0.5 * (1 - pan))
    R[i : i + len(sig)] += sig * np.sqrt(0.5 * (1 + pan))

def env(n, a, r):
    t = np.arange(n) / SR
    e = np.minimum(1, t / max(a, 1e-4))
    rel = int(r * SR)
    if rel and rel < n:
        e[-rel:] *= np.linspace(1, 0, rel)
    return e

def lowpass(x, f):
    return sosfilt(butter(2, f, fs=SR, output="sos"), x)

def pad_note(m, length):
    n = int(length * SR)
    t = np.arange(n) / SR
    f = hz(m)
    s = np.zeros(n)
    for d in (-0.07, 0.0, 0.06):  # three detuned soft saws (few harmonics)
        ff = f * 2 ** (d / 12)
        for k in range(1, 7):
            s += np.sin(2 * np.pi * ff * k * t + rng.uniform(0, 6.28)) / k ** 1.6
    s = lowpass(s, 1800)
    return s * env(n, 1.1, 1.2) * 0.05

def piano(m, length=1.6):
    n = int(length * SR)
    t = np.arange(n) / SR
    f = hz(m)
    s = np.sin(2 * np.pi * f * t) + 0.35 * np.sin(2 * np.pi * 2 * f * t) * np.exp(-t * 3) + 0.12 * np.sin(2 * np.pi * 3 * f * t) * np.exp(-t * 5)
    return s * np.exp(-t * 2.6) * np.minimum(1, t / 0.004) * 0.11

def bass(m, length):
    n = int(length * SR)
    t = np.arange(n) / SR
    f = hz(m)
    s = np.sin(2 * np.pi * f * t) + 0.25 * np.sin(2 * np.pi * 2 * f * t)
    return s * env(n, 0.02, 0.25) * np.exp(-t * 0.6) * 0.16

def kick():
    n = int(0.45 * SR)
    t = np.arange(n) / SR
    f = 48 + 70 * np.exp(-t * 32)
    return np.sin(2 * np.pi * np.cumsum(f) / SR) * np.exp(-t * 9) * 0.32

def shaker():
    n = int(0.09 * SR)
    t = np.arange(n) / SR
    s = rng.standard_normal(n)
    s = sosfilt(butter(2, 6500, btype="high", fs=SR, output="sos"), s)
    return s * np.exp(-t * 55) * 0.035

# arrangement
bar = 0
t = 0.0
arp_pattern = [0, 1, 2, 3, 2, 1, 2, 3]  # eighths through the voicing
while t < END_T:
    root, voicing = CHORDS[bar % 4]
    # pad holds the whole bar
    for m in voicing[:3]:
        add(pad_note(m, BAR + 0.6), t, pan=rng.uniform(-0.4, 0.4))
    # bass enters on bar 2
    if bar >= 2:
        add(bass(root, BEAT * 1.9), t, gain=1.0)
        add(bass(root, BEAT * 1.9), t + 2 * BEAT, gain=0.8)
    # piano arpeggio: quarters in the first bars, eighths after
    step = BEAT / 2 if bar >= 3 else BEAT
    k = 0
    while k * step < BAR - 1e-6:
        m = voicing[arp_pattern[k % 8]] + (12 if bar >= 8 and k % 4 == 3 else 0)
        add(piano(m), t + k * step, pan=0.25 if k % 2 else -0.25, gain=0.9 if k % 2 else 1.0)
        k += 1
    # kick from bar 4, shaker from bar 6 (the app scenes)
    if bar >= 4:
        for b in range(4):
            add(kick(), t + b * BEAT, gain=0.85 if b % 2 else 1.0)
    if bar >= 6:
        for e in range(8):
            add(shaker(), t + e * BEAT / 2, pan=0.35, gain=1.0 if e % 2 else 0.6)
    t += BAR
    bar += 1

# end card: one long D chord with a few high piano notes
for m in [50, 62, 66, 69, 74]:
    add(pad_note(m, DUR - t), t, pan=rng.uniform(-0.3, 0.3), gain=1.1)
add(bass(38, 4.0), t, gain=1.1)
for i, m in enumerate([74, 78, 81, 86]):
    add(piano(m, 3.0), t + i * BEAT, pan=0.2 * (-1) ** i)

# small room reverb
ir_n = int(2.2 * SR)
ir_t = np.arange(ir_n) / SR
irL = rng.standard_normal(ir_n) * np.exp(-ir_t * 2.8)
irR = rng.standard_normal(ir_n) * np.exp(-ir_t * 2.8)
irL, irR = lowpass(irL, 5000), lowpass(irR, 5000)
wetL = fftconvolve(L, irL)[:N] * 0.018
wetR = fftconvolve(R, irR)[:N] * 0.018
L, R = L + wetL, R + wetR

# fades and level
fade_in, fade_out = int(1.2 * SR), int(1.6 * SR)
for ch in (L, R):
    ch[:fade_in] *= np.linspace(0, 1, fade_in)
    ch[-fade_out:] *= np.linspace(1, 0, fade_out)
peak = max(np.abs(L).max(), np.abs(R).max())
L, R = L / peak * 0.85, R / peak * 0.85

out = (np.stack([L, R], axis=1) * 32767).astype(np.int16)
import wave
OUT = sys.argv[3] if len(sys.argv) > 3 else "music.wav"
with wave.open(OUT, "wb") as w:
    w.setnchannels(2)
    w.setsampwidth(2)
    w.setframerate(SR)
    w.writeframes(out.tobytes())
print("wrote", OUT, round(DUR, 1), "s")
