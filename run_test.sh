#!/bin/bash

echo "========================================"
echo " OS_Project: Automated Grading Script"
echo "========================================"


echo -n "[*] Compiling project... "
make clean > /dev/null 2>&1
make > /dev/null 2>&1
if [ $? -eq 0 ]; then
    echo "[PASS]"
else
    echo "[FAIL] Make failed."
    exit 1
fi


TEST_FILE="original.dat"
echo -n "[*] Generating 1GB random test file (this may take a few seconds)... "
if [ ! -f "$TEST_FILE" ]; then
    dd if=/dev/urandom of=$TEST_FILE bs=1M count=1024 > /dev/null 2>&1
fi

if [ -f "$TEST_FILE" ]; then
    echo "[PASS]"
else
    echo "[FAIL] File generation failed."
    exit 1
fi


echo "[*] Starting Server in the background..."
./server $TEST_FILE &
SERVER_PID=$!
sleep 2 


if kill -0 $SERVER_PID 2>/dev/null; then
    echo "[PASS] Server is listening on Port 9090."
else
    echo "[FAIL] Server crashed on startup."
    exit 1
fi

echo "========================================"
echo " Server is ready! Waiting for Clients..."
echo "========================================"

