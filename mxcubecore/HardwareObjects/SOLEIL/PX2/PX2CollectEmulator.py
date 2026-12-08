# encoding: utf-8
"""Collection emulator, calling an external program to generate data images.
Written originally for Global Phasing simcal,
but could be made to work with other systems

License:

This file is part of MXCuBE.

MXCuBE is free software: you can redistribute it and/or modify
it under the terms of the GNU Lesser General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

MXCuBE is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
GNU Lesser General Public License for more details.

You should have received a copy of the GNU Lesser General Public License
along with MXCuBE. If not, see <https://www.gnu.org/licenses/>.
"""
__copyright__ = """ Copyright © 2026 by Synchrotron SOLEIL"""
__license__ = "LGPLv3+"
__author__ = "Martin Savko"

from mxcubecore.HardwareObjects.Gphl.CollectEmulator import CollectEmulator

from speech import speech
from useful_routines import DEFAULT_BROKER_PORT

class PX2CollectEmulator(CollectEmulator, speech):

    def __init__(self, name):
        super().__init__(name)
        speech.__init__(self, port=DEFAULT_BROKER_PORT, service="collect", verbose=False)
