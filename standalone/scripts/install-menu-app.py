#!/usr/bin/env python3
"""Inject the BeamMMO app into the bundled BeamMP-compatible client zip."""
import os, shutil, sys, tempfile, zipfile

root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
zip_path = os.path.join(root, 'p2p-engine', 'assets', 'beammp-autoqueue.zip')
app_src = os.path.join(root, 'standalone', 'menu', 'BeamMMO')

with tempfile.TemporaryDirectory() as tmp:
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(tmp)
    dest = os.path.join(tmp, 'ui', 'modules', 'apps', 'BeamMMO')
    os.makedirs(dest, exist_ok=True)
    for name in os.listdir(app_src):
        shutil.copy2(os.path.join(app_src, name), os.path.join(dest, name))
    backup = zip_path + '.before-standalone'
    if not os.path.exists(backup):
        shutil.copy2(zip_path, backup)
    with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_STORED) as zf:
        for base, _, files in os.walk(tmp):
            for name in files:
                full = os.path.join(base, name)
                zf.write(full, os.path.relpath(full, tmp))
print('added BeamMMO menu app to', zip_path)
