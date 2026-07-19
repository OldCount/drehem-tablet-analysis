"""
cvd_sim.py — simuleert kleurenblindheid (deuteranopie en protanopie) op een PNG.

Gebruik:  python3 cvd_sim.py figures_v3/figuur3_samenstelling.png
Schrijft: <stem>_deutan.png en <stem>_protan.png naast het origineel.

Methode: Machado, Oliveira & Fernandes (2009), ernst 1,0, toegepast in
gelineariseerde sRGB-ruimte. Zuiver numpy + matplotlib, geen extra afhankelijkheden.
"""

import sys
from pathlib import Path

import numpy as np
import matplotlib.pyplot as plt

MACHADO = {
    "protan": np.array([[0.152286, 1.052583, -0.204868],
                        [0.114503, 0.786281, 0.099216],
                        [-0.003882, -0.048116, 1.051998]]),
    "deutan": np.array([[0.367322, 0.860646, -0.227968],
                        [0.280085, 0.672501, 0.047413],
                        [-0.011820, 0.042940, 0.968881]]),
}

def srgb_to_linear(c):
    return np.where(c <= 0.04045, c / 12.92, ((c + 0.055) / 1.055) ** 2.4)

def linear_to_srgb(c):
    return np.where(c <= 0.0031308, c * 12.92, 1.055 * np.clip(c, 0, None) ** (1 / 2.4) - 0.055)

def simulate(path):
    img = plt.imread(path)          # float 0..1, HxWx3 of HxWx4
    rgb = img[..., :3]
    alpha = img[..., 3:] if img.shape[-1] == 4 else None
    lin = srgb_to_linear(rgb)
    for kind, M in MACHADO.items():
        sim = np.einsum("ij,hwj->hwi", M, lin)
        out = np.clip(linear_to_srgb(sim), 0, 1)
        if alpha is not None:
            out = np.concatenate([out, alpha], axis=-1)
        dest = path.with_name(f"{path.stem}_{kind}.png")
        plt.imsave(dest, out)
        print(f"geschreven: {dest}")

if __name__ == "__main__":
    for arg in sys.argv[1:]:
        simulate(Path(arg))
