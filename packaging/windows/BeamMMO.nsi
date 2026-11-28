!include "MUI2.nsh"

!define APPNAME "BeamMMO"
!define VERSION "0.0.3"
!define PUBLISHER "manicphase"

Name "${APPNAME} ${VERSION}"
OutFile "BeamMMO-Setup-${VERSION}.exe"
InstallDir "$LOCALAPPDATA\BeamMMO"
InstallDirRegKey HKCU "Software\BeamMMO" "InstallDir"
RequestExecutionLevel user
SetCompressor /SOLID lzma

!define MUI_ABORTWARNING
!insertmacro MUI_PAGE_WELCOME
!insertmacro MUI_PAGE_DIRECTORY
!insertmacro MUI_PAGE_INSTFILES
!insertmacro MUI_PAGE_FINISH
!insertmacro MUI_LANGUAGE "English"

VIProductVersion "0.0.3.0"
VIAddVersionKey /LANG=1033 "ProductName" "${APPNAME}"
VIAddVersionKey /LANG=1033 "ProductVersion" "${VERSION}"
VIAddVersionKey /LANG=1033 "CompanyName" "${PUBLISHER}"
VIAddVersionKey /LANG=1033 "FileDescription" "BeamMMO P2P BeamNG installer"
VIAddVersionKey /LANG=1033 "FileVersion" "${VERSION}"
VIAddVersionKey /LANG=1033 "LegalCopyright" "AGPL-3.0; see LICENSES"

Section "BeamMMO" SecMain
  SetOutPath "$INSTDIR"
  File "beam-p2p-agent.exe"
  File "BeamMP-Launcher.exe"
  File "BeamMMO.cmd"
  File "beammp.zip"
  File "README.txt"
  File /r "LICENSES"

  CreateDirectory "$SMPROGRAMS\BeamMMO"
  CreateShortCut "$SMPROGRAMS\BeamMMO\BeamMMO.lnk" "$INSTDIR\BeamMMO.cmd" "" "$INSTDIR\beam-p2p-agent.exe" 0
  CreateShortCut "$SMPROGRAMS\BeamMMO\BeamMP Launcher.lnk" "$INSTDIR\BeamMP-Launcher.exe" "--no-download"
  CreateShortCut "$SMPROGRAMS\BeamMMO\README.lnk" "$INSTDIR\README.txt"
  CreateShortCut "$SMPROGRAMS\BeamMMO\Uninstall.lnk" "$INSTDIR\Uninstall.exe"
  CreateShortCut "$DESKTOP\BeamMMO.lnk" "$INSTDIR\BeamMMO.cmd" "" "$INSTDIR\beam-p2p-agent.exe" 0

  WriteUninstaller "$INSTDIR\Uninstall.exe"
  WriteRegStr HKCU "Software\BeamMMO" "InstallDir" "$INSTDIR"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "DisplayName" "${APPNAME} ${VERSION}"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "DisplayVersion" "${VERSION}"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "Publisher" "${PUBLISHER}"
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "UninstallString" '"$INSTDIR\Uninstall.exe"'
  WriteRegStr HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "InstallLocation" "$INSTDIR"
  WriteRegDWORD HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "NoModify" 1
  WriteRegDWORD HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO" "NoRepair" 1
SectionEnd

Section "Uninstall"
  Delete "$INSTDIR\beam-p2p-agent.exe"
  Delete "$INSTDIR\BeamMP-Launcher.exe"
  Delete "$INSTDIR\BeamMMO.cmd"
  Delete "$INSTDIR\beammp.zip"
  Delete "$INSTDIR\README.txt"
  Delete "$INSTDIR\Uninstall.exe"
  RMDir /r "$INSTDIR\LICENSES"
  Delete "$SMPROGRAMS\BeamMMO\BeamMMO.lnk"
  Delete "$SMPROGRAMS\BeamMMO\BeamMP Launcher.lnk"
  Delete "$SMPROGRAMS\BeamMMO\README.lnk"
  Delete "$SMPROGRAMS\BeamMMO\Uninstall.lnk"
  RMDir "$SMPROGRAMS\BeamMMO"
  Delete "$DESKTOP\BeamMMO.lnk"
  RMDir "$INSTDIR"
  DeleteRegKey HKCU "Software\Microsoft\Windows\CurrentVersion\Uninstall\BeamMMO"
  DeleteRegKey HKCU "Software\BeamMMO"
SectionEnd
