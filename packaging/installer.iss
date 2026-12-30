; MQTT Tester kurulum programı (Inno Setup 6)
; Derleme: ISCC.exe /DAppVersion=0.1.0 packaging\installer.iss
; Girdi: dist\MQTTTester\  ·  Çıktı: dist\MQTTTester-Setup-<sürüm>.exe

#ifndef AppVersion
  #define AppVersion "0.0.0"
#endif
#define AppName "MQTT Tester"
#define AppExe "MQTTTester.exe"

[Setup]
AppId={{30DBE4BC-75BD-46AD-95C2-A244797FA748}
AppName={#AppName}
AppVersion={#AppVersion}
AppVerName={#AppName} {#AppVersion}
AppPublisher=MQTT Tester
AppPublisherURL=https://github.com/trkorn01
DefaultDirName={autopf}\{#AppName}
DefaultGroupName={#AppName}
DisableProgramGroupPage=yes
; Yönetici yetkisi gerekmez; kullanıcı isterse tüm kullanıcılar için kurabilir
PrivilegesRequired=lowest
PrivilegesRequiredOverridesAllowed=dialog
OutputDir=..\dist
OutputBaseFilename=MQTTTester-Setup-{#AppVersion}
SetupIconFile=icon.ico
UninstallDisplayIcon={app}\{#AppExe}
UninstallDisplayName={#AppName}
Compression=lzma2/max
SolidCompression=yes
WizardStyle=modern
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
MinVersion=10.0
; Uygulama açıkken kurulum/kaldırma kapatmasını ister
AppMutex=Global\TesterMqttSingleInstance
CloseApplications=yes
LicenseFile=..\LICENSE

[Languages]
Name: "turkish"; MessagesFile: "compiler:Languages\Turkish.isl"
Name: "english"; MessagesFile: "compiler:Default.isl"

[Tasks]
Name: "desktopicon"; Description: "Masaüstüne kısayol oluştur"; GroupDescription: "Kısayollar:"
Name: "autostart"; Description: "Windows açılınca başlat (sistem tepsisinde)"; GroupDescription: "Başlangıç:"; Flags: unchecked

[Files]
Source: "..\dist\MQTTTester\*"; DestDir: "{app}"; Flags: ignoreversion recursesubdirs createallsubdirs

[Icons]
Name: "{group}\{#AppName}"; Filename: "{app}\{#AppExe}"
Name: "{group}\{#AppName} kaldır"; Filename: "{uninstallexe}"
Name: "{autodesktop}\{#AppName}"; Filename: "{app}\{#AppExe}"; Tasks: desktopicon
Name: "{userstartup}\{#AppName}"; Filename: "{app}\{#AppExe}"; Parameters: "--no-browser"; Tasks: autostart

[Run]
Filename: "{app}\{#AppExe}"; Description: "{#AppName} uygulamasını başlat"; Flags: nowait postinstall skipifsilent

; Ayarlar %APPDATA%\MQTT Tester içinde kalır; kaldırınca silinmez (yeniden kurulumda korunur).
