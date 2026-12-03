
const similarityService = require('../services/similarity.service');

const MAX_PROFILE_ID = 18446744073709551615n;

async function getSimilar(req, res, next) {
    try {
        const profileId = req.params.id;

        // Validate the profile ID.
        if (
            !/^[1-9]\d{0,19}$/.test(profileId) ||
            BigInt(profileId) > MAX_PROFILE_ID
        ) {
            return res.status(400).json({
                error: 'Invalid profile ID'
            });
        }

        const data = await similarityService.getSimilarProfiles(
            profileId
        );

        if (data === null) {
            return res.status(404).json({
                error: 'Profile not found'
            });
        }

        return res.status(200).json(data);

    } catch (error) {
        next(error);
    }
}

module.exports = {
    getSimilar
};
