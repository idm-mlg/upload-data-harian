@echo off
setlocal

:: ============================================================================
:: KONFIGURASI BUILD DUAL-ARCH (32-BIT & 64-BIT) UNTUK WINDOWS 7 KE ATAS
:: ============================================================================
set "SCRIPT_NAME=app.py"
set "APP_NAME=UploadDataHarian"
set "ICON_FILE=app.ico"
set "ICON_PATH=%~dp0%ICON_FILE%"
set "LIBS=pymysql cryptography==41.0.7"

set "PY32_DIR=C:\Python38-32"
set "PY64_DIR=C:\Python38-64"
set "PY32_URL=https://www.python.org/ftp/python/3.8.10/python-3.8.10.exe"
set "PY64_URL=https://www.python.org/ftp/python/3.8.10/python-3.8.10-amd64.exe"

cd /d "%~dp0"

if not exist "%SCRIPT_NAME%" (
    echo [ERROR] File %SCRIPT_NAME% tidak ditemukan di %~dp0
    goto :FAIL
)

if not exist "%ICON_PATH%" (
    echo [ERROR] File icon %ICON_PATH% tidak ditemukan.
    goto :FAIL
)

if not exist "installers" mkdir "installers"
if not exist "release" mkdir "release"

:: ============================================================================
:: TAHAP 1: SIAPKAN PYTHON 3.8.10 32-BIT (x86)
:: ============================================================================
:CHECK_32
if exist "%PY32_DIR%\python.exe" goto :BUILD_32
echo [1/4] Mengunduh Python 3.8.10 32-bit...
curl -L -o "installers\python-3.8.10-x86.exe" "%PY32_URL%"
if errorlevel 1 goto :FAIL

echo [1/4] Menginstal Python 3.8.10 32-bit ke %PY32_DIR%...
"installers\python-3.8.10-x86.exe" /quiet InstallAllUsers=0 TargetDir="%PY32_DIR%" PrependPath=0 Include_test=0
if not exist "%PY32_DIR%\python.exe" (
    echo [ERROR] Gagal menginstal Python 3.8.10 32-bit.
    goto :FAIL
)

:: ============================================================================
:: TAHAP 2: BUILD VERSI 32-BIT (UploadDataHarian_x86.exe)
:: ============================================================================
:BUILD_32
echo.
echo [2/4] Membangun %APP_NAME%_x86.exe (32-bit)...
if not exist "venv_32\Scripts\python.exe" (
    "%PY32_DIR%\python.exe" -m venv venv_32
)

"venv_32\Scripts\python.exe" -m pip install --upgrade pip
"venv_32\Scripts\pip.exe" install pyinstaller==5.13.2 %LIBS%
if errorlevel 1 goto :FAIL

set "UCRT32="
if exist "C:\Program Files (x86)\Windows Kits\10\Redist\ucrt\DLLs\x86\ucrtbase.dll" (
    set "UCRT32=C:\Program Files (x86)\Windows Kits\10\Redist\ucrt\DLLs\x86"
) else (
    for /d %%D in ("C:\Program Files (x86)\Windows Kits\10\Redist\10.*") do (
        if exist "%%~D\ucrt\DLLs\x86\ucrtbase.dll" set "UCRT32=%%~D\ucrt\DLLs\x86"
    )
)

set "DLL32_ARGS="
if defined UCRT32 (
    set DLL32_ARGS=--add-binary="%UCRT32%\*.dll;."
) else (
    if exist "C:\Windows\SysWOW64\ucrtbase.dll" (
        set DLL32_ARGS=--add-binary="C:\Windows\SysWOW64\ucrtbase.dll;."
    )
    if exist "C:\Windows\SysWOW64\downlevel\api-ms-win-crt-*.dll" (
        set DLL32_ARGS=%DLL32_ARGS% --add-binary="C:\Windows\SysWOW64\downlevel\api-ms-win-crt-*.dll;."
    )
)

"venv_32\Scripts\pyinstaller.exe" --noconfirm --clean --onefile --windowed ^
  --name "%APP_NAME%_x86" ^
  --icon="%ICON_PATH%" ^
  --add-data="%ICON_PATH%;." ^
  --hidden-import=pymysql ^
  --collect-all pymysql ^
  --collect-all cryptography ^
  %DLL32_ARGS% ^
  --distpath "release" ^
  --workpath "build_32" ^
  --specpath "build_32" ^
  "%SCRIPT_NAME%"
if errorlevel 1 goto :FAIL

:: ============================================================================
:: TAHAP 3: SIAPKAN PYTHON 3.8.10 64-BIT (x64)
:: ============================================================================
:CHECK_64
if exist "%PY64_DIR%\python.exe" goto :BUILD_64
echo.
echo [3/4] Mengunduh Python 3.8.10 64-bit...
curl -L -o "installers\python-3.8.10-amd64.exe" "%PY64_URL%"
if errorlevel 1 goto :FAIL

echo [3/4] Menginstal Python 3.8.10 64-bit ke %PY64_DIR%...
"installers\python-3.8.10-amd64.exe" /quiet InstallAllUsers=0 TargetDir="%PY64_DIR%" PrependPath=0 Include_test=0
if not exist "%PY64_DIR%\python.exe" (
    echo [ERROR] Gagal menginstal Python 3.8.10 64-bit.
    goto :FAIL
)

:: ============================================================================
:: TAHAP 4: BUILD VERSI 64-BIT (UploadDataHarian_x64.exe)
:: ============================================================================
:BUILD_64
echo.
echo [4/4] Membangun %APP_NAME%_x64.exe (64-bit)...
if not exist "venv_64\Scripts\python.exe" (
    "%PY64_DIR%\python.exe" -m venv venv_64
)

"venv_64\Scripts\python.exe" -m pip install --upgrade pip
"venv_64\Scripts\pip.exe" install pyinstaller==5.13.2 %LIBS%
if errorlevel 1 goto :FAIL

set "UCRT64="
if exist "C:\Program Files (x86)\Windows Kits\10\Redist\ucrt\DLLs\x64\ucrtbase.dll" (
    set "UCRT64=C:\Program Files (x86)\Windows Kits\10\Redist\ucrt\DLLs\x64"
) else (
    for /d %%D in ("C:\Program Files (x86)\Windows Kits\10\Redist\10.*") do (
        if exist "%%~D\ucrt\DLLs\x64\ucrtbase.dll" set "UCRT64=%%~D\ucrt\DLLs\x64"
    )
)

set "DLL64_ARGS="
if defined UCRT64 (
    set DLL64_ARGS=--add-binary="%UCRT64%\*.dll;."
) else (
    if exist "C:\Windows\System32\ucrtbase.dll" (
        set DLL64_ARGS=--add-binary="C:\Windows\System32\ucrtbase.dll;."
    )
    if exist "C:\Windows\System32\downlevel\api-ms-win-crt-*.dll" (
        set DLL64_ARGS=%DLL64_ARGS% --add-binary="C:\Windows\System32\downlevel\api-ms-win-crt-*.dll;."
    )
)

"venv_64\Scripts\pyinstaller.exe" --noconfirm --clean --onefile --windowed ^
  --name "%APP_NAME%_x64" ^
  --icon="%ICON_PATH%" ^
  --add-data="%ICON_PATH%;." ^
  --hidden-import=pymysql ^
  --collect-all pymysql ^
  --collect-all cryptography ^
  %DLL64_ARGS% ^
  --distpath "release" ^
  --workpath "build_64" ^
  --specpath "build_64" ^
  "%SCRIPT_NAME%"
if errorlevel 1 goto :FAIL

echo.
echo ============================================================================
echo BUILD SELESAI! File siap distribusi tersedia di folder release\:
echo   1. release\%APP_NAME%_x86.exe  (32-bit - Windows 7/8/10/11 32 ^& 64-bit)
echo   2. release\%APP_NAME%_x64.exe  (64-bit - Windows 7/8/10/11 64-bit)
echo ============================================================================
pause
exit /b 0

:FAIL
echo.
echo [GAGAL] Proses build terhenti. Periksa pesan error di atas.
pause
exit /b 1