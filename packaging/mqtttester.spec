# PyInstaller tanımı: python -m PyInstaller packaging/mqtttester.spec --noconfirm
# Çıktı: dist/MQTTTester/MQTTTester.exe (tek klasör; kurulum programı bu klasörü paketler)
import re
from pathlib import Path

from PyInstaller.utils.hooks import collect_submodules
from PyInstaller.utils.win32.versioninfo import (FixedFileInfo, StringFileInfo, StringStruct,
                                                 StringTable, VarFileInfo, VarStruct, VSVersionInfo)

ROOT = Path(SPECPATH).parent
VERSION = re.search(r'__version__ = "([^"]+)"', (ROOT / "mqtttester" / "__init__.py").read_text(encoding="utf-8")).group(1)
nums = tuple(int(x) for x in (VERSION.split(".") + ["0", "0", "0"])[:4])

version_info = VSVersionInfo(
    ffi=FixedFileInfo(filevers=nums, prodvers=nums),
    kids=[
        StringFileInfo([StringTable("041F04B0", [
            StringStruct("CompanyName", "MQTT Tester"),
            StringStruct("FileDescription", "MQTT Tester - MQTT 3.1.1 ve 5.0 test aracı"),
            StringStruct("FileVersion", VERSION),
            StringStruct("InternalName", "MQTTTester"),
            StringStruct("OriginalFilename", "MQTTTester.exe"),
            StringStruct("ProductName", "MQTT Tester"),
            StringStruct("ProductVersion", VERSION),
            StringStruct("LegalCopyright", "MIT Lisansı"),
        ])]),
        VarFileInfo([VarStruct("Translation", [0x041F, 1200])]),
    ],
)

a = Analysis(
    [str(ROOT / "packaging" / "launcher.py")],
    pathex=[str(ROOT)],
    datas=[
        (str(ROOT / "mqtttester" / "web" / "static"), "mqtttester/web/static"),
        (str(ROOT / "mqtttester" / "assets"), "mqtttester/assets"),
    ],
    hiddenimports=collect_submodules("uvicorn") + ["pystray._win32"],
    excludes=["tkinter", "pytest", "IPython", "numpy"],
    noarchive=False,
)
pyz = PYZ(a.pure)
exe = EXE(
    pyz, a.scripts, [],
    exclude_binaries=True,
    name="MQTTTester",
    icon=str(ROOT / "packaging" / "icon.ico"),
    version=version_info,
    console=False,
    upx=False,
)
coll = COLLECT(exe, a.binaries, a.datas, name="MQTTTester", upx=False)
