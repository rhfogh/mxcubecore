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

from mxcubecore.HardwareObjects.Gphl.GphlWorkflow import GphlWorkflow

import traceback
from speech import speech
from useful_routines import DEFAULT_BROKER_PORT

class PX2GphlWorkflow(GphlWorkflow, speech):

    def __init__(self, name):
        super().__init__(name)
        speech.__init__(self, port=DEFAULT_BROKER_PORT, service="gphl_workflow", verbose=False)

    def process_centring_request(self, payload, correlation_id):
        # Used for transcal only - anything else is data collection related
        request_centring = payload

        logging.getLogger("user_level_log").info(
            "Start centring no. %s of %s",
            request_centring.currentSettingNo,
            request_centring.totalRotations,
        )

        # Rotate sample to RotationSetting
        goniostatRotation = request_centring.goniostatRotation
        goniostatTranslation = goniostatRotation.translation

        if self._data_collection_group is None:
            gphl_workflow_model = self._queue_entry.get_data_model()
            new_dcg_name = "GPhL Translational calibration"
            new_dcg_model = queue_model_objects.TaskGroup()
            new_dcg_model.set_enabled(True)
            new_dcg_model.set_name(new_dcg_name)
            new_dcg_model.set_number(
                gphl_workflow_model.get_next_number_for_name(new_dcg_name)
            )
            self._data_collection_group = new_dcg_model
            self._add_to_queue(gphl_workflow_model, new_dcg_model)

        if request_centring.currentSettingNo < 2:
            # Start without fine zoom setting
            self._use_fine_zoom = False
        elif not self._use_fine_zoom and goniostatRotation.translation is not None:
            # We are moving to having recentered positions -
            # Set or prompt for fine zoom
            self._use_fine_zoom = True
            zoom_motor = HWR.beamline.sample_view.zoom
            if zoom_motor:
                try:
                    # Zoom to the last predefined position
                    # - that should be the largest magnification
                    ll0 = zoom_motor.get_predefined_positions_list()
                    if ll0:
                        logging.getLogger("user_level_log").info(
                            "Sample re-centring now active - Zooming in."
                        )
                        zoom_motor.moveToPosition(ll0[-1])
                    else:
                        self.log.warning("No predefined positions for zoom motor.")
                except:
                    self.log.info("Could not set higher zoom, please check.")
                    self.log.debug(traceback.format_exc())
            else:
                logging.getLogger("user_level_log").info(
                    "Sample re-centring now active - Zoom in before continuing."
                )

        settings = goniostatRotation.axisSettings.copy()
        if goniostatTranslation is not None:
            settings.update(goniostatTranslation.axisSettings)
        centring_queue_entry = self.enqueue_sample_centring(motor_settings=settings)
        goniostatTranslation, dummy = self.execute_sample_centring(
            centring_queue_entry, goniostatRotation
        )

        if request_centring.currentSettingNo >= request_centring.totalRotations:
            return_status = "DONE"
        else:
            return_status = "NEXT"

        return GphlMessages.CentringDone(
            return_status,
            timestamp=time.time(),
            goniostatTranslation=goniostatTranslation,
        )

    #def get_emulation_crystal_data(self, sample_name=None):
        #"""If sample is a test data set for emulation, get crystal data

        #Returns:
            #Optional[str]
        #"""
        #sample_dir = self.get_emulation_sample_dir(sample_name=sample_name)
        #dirname = os.path.dirname(sample_dir)
        #basename = os.path.basename(sample_dir)

        #sample_dir = os.path.join(dirname, basename.strip("-"))

        #if os.path.isdir(sample_dir):
            #crystal_file = os.path.join(sample_dir, "crystal.nml")
            #if not os.path.isfile(crystal_file):
                #raise ValueError(
                    #"Emulator crystal data file %s does not exist" % crystal_file
                #)
            ## in spite of the simcal_crystal_list name this returns an OrderedDict
            #crystal_data = f90nml.read(crystal_file)["simcal_crystal_list"]
            #if isinstance(crystal_data, list):
                #crystal_data = crystal_data[0]
            #hklfile = os.path.join(sample_dir, "sample.hkli")
            #if not os.path.isfile(hklfile):
                #raise ValueError("Emulator hkli file %s does not exist" % hklfile)
        #else:
            #raise RuntimeError(
                #"No emulation data found for %s at %s " % (sample_name, sample_dir)
            #)
        #return crystal_data, hklfile