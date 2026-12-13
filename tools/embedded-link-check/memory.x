/* The memory of the board check.py links for. The binary never runs, so
   the regions only have to hold it; FLASH is large enough for the debug
   build. check.py reads the FLASH range from this file. */
MEMORY
{
  FLASH : ORIGIN = 0x08000000, LENGTH = 16M
  RAM : ORIGIN = 0x20000000, LENGTH = 256K
}
