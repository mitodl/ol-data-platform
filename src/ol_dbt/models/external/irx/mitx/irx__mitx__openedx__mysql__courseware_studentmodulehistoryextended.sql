with studentmodulehistoryextended as (
    select * from {{ ref('stg__mitxresidential__openedx__courseware_studentmodulehistoryextended') }}
)

, studentmodule as (
    select * from {{ ref('stg__mitxresidential__openedx__courseware_studentmodule') }}
)

-- StarRocks serializes each chunk it sends through an exchange as one LZ4 input,
-- which must stay under 2,113,929,216 bytes, and an exchange chunk holds up to
-- chunk_size rows (4096 by default). state_data reaches 14.95 MB and 150,722 rows
-- are over 1 MiB (production, 2026-12-14), so a default chunk of large rows failed
-- the 2026-12-11 build with "The input size for compression should be less than
-- 2113929216". 64 rows of the largest state stay under 1 GiB.
select
    {{ session_variables_hint({'chunk_size': 64}) }}
    studentmodule.courserun_readable_id as course_id
    , studentmodule.user_id
    , studentmodule.coursestructure_block_id as module_id
    , studentmodule.coursestructure_block_category as module_type
    , studentmodulehistoryextended.studentmodule_state_data as state_data
    , studentmodulehistoryextended.studentmodule_problem_grade as grade
    , studentmodulehistoryextended.studentmodule_problem_max_grade as max_grade
    , studentmodulehistoryextended.studentmodule_created_on as created
from studentmodulehistoryextended
inner join studentmodule on studentmodulehistoryextended.studentmodule_id = studentmodule.studentmodule_id
