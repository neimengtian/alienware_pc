@echo off
chcp 65001 >nul
echo ========================================
echo 取消定时关机
echo ========================================
echo.
echo 正在取消定时关机任务...
echo.

shutdown /a

if %errorlevel% equ 0 (
    echo 定时关机已成功取消！
    echo.
) else (
    echo 取消失败，可能没有正在进行的关机任务。
    echo.
)

pause




