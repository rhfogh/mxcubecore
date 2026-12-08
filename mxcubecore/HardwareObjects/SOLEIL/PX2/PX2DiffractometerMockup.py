#
#  Project: MXCuBE
#  https://github.com/mxcube
#
#  This file is part of MXCuBE software.
#
#  MXCuBE is free software: you can redistribute it and/or modify
#  it under the terms of the GNU Lesser General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  MXCuBE is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU Lesser General Public License for more details.
#
#   You should have received a copy of the GNU Lesser General Public License
#  along with MXCuBE. If not, see <http://www.gnu.org/licenses/>.

import logging
from mxcubecore.HardwareObjects.mockup.DiffractometerMockup import DiffractometerMockup

from useful_routines import (
    get_redis_connection,
    get_name_pattern_complement,
    get_result_position,
)

class PX2DiffractometerMockup(DiffractometerMockup):
    def __init__(self, name):
        super().__init__(name)
        self.redis = get_redis_connection()

    def init(self):
        super().init()
        self.connect(self.nstate_equipment_hwobj_dict["zoom"], "valueChanged", self.zoom_changed)

    def zoom_changed(self, zoom=None):
        print(f"zoom_changed {zoom}")
        ppm = self.get_pixels_per_mm()
        print(f"ppm {ppm}")
        self.emit("pixelsPerMmChanged", (ppm,))

    def get_camera_list(self):
        camera_list = [
            "auto",
            "oav",
            "cam14_quad",
            "cam14_1",
            "cam14_2",
            "cam14_3",
            "cam14_4",
            "cam1",
            "cam6",
            "cam8",
            "cam13",
            "murko",
        ]
        return camera_list

    def get_current_camera(self):
        current_camera = self.redis.get("mxcube_camera").decode()
        return current_camera

    def set_current_camera(self, camera):
        if camera != "auto":
            self.redis.set("mxcube_camera", camera)

    def use_sample_changer(self):
        return True

    def accept_centring(self):
        return True

    def user_confirms_centring(self):
        return False

    def manual_centring(self):
        return self.get_positions()

