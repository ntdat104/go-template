// Package apperr defines business error codes and the application error type.
//
// A code has 7 digits: the first 3 are the HTTP status, the last 4 are a sequence (e.g. 4000012).
// Messages for each code live in internal/i18n/locales/*.json.
package apperr

import "net/http"

type Code int

const (
	// 200 - OK
	Success Code = 2000000

	// 400 - BAD_REQUEST
	InvalidPathVariable              Code = 4000001
	MissingRequestParam              Code = 4000002
	IsMaleRequired                   Code = 4000003
	EmailRequired                    Code = 4000004
	InvalidEmailFormat               Code = 4000005
	PhoneNumberRequired              Code = 4000006
	InvalidPhoneNumberFormat         Code = 4000007
	ImageURLTooLong                  Code = 4000008
	IDRequired                       Code = 4000009
	InvalidParameters                Code = 4000010
	WorkflowTenantCodeRequired       Code = 4000011
	WorkflowNameRequired             Code = 4000012
	WorkflowNameTooLong              Code = 4000013
	WorkflowVersionRequired          Code = 4000014
	WorkflowVersionInvalid           Code = 4000015
	WorkflowStatusInvalid            Code = 4000016
	WorkflowDefinitionRequired       Code = 4000017
	WorkflowAlreadyExists            Code = 4000018
	WorkflowDefinitionInvalid        Code = 4000019
	WorkflowStartNodeRequired        Code = 4000020
	WorkflowNodesRequired            Code = 4000021
	WorkflowEdgesRequired            Code = 4000022
	WorkflowNodeIDRequired           Code = 4000023
	WorkflowNodeTypeRequired         Code = 4000024
	WorkflowEdgeFromRequired         Code = 4000025
	WorkflowEdgeToRequired           Code = 4000026
	SessionNotInProgress             Code = 4000027
	SessionNodeNotActive             Code = 4000028
	StatusRequired                   Code = 4000029
	StatusInvalid                    Code = 4000030
	SessionInvalidChannel            Code = 4000031
	WorkflowCannotEditDeprecated     Code = 4000033
	WorkflowCannotChangeStatusDeprec Code = 4000034
	WorkflowInvalidStatusTransition  Code = 4000035
	FileRequired                     Code = 4000036
	FileTooLarge                     Code = 4000037
	FileNotAnImage                   Code = 4000038
	FileNumberTooMuch                Code = 4000039
	SessionNodeIDRequired            Code = 4000040
	WorkflowNotActive                Code = 4000041
	InputValidationFailed            Code = 4000042
	ImageUploadFailed                Code = 4000043

	// 401 / 403 / 404 / 405 / 409
	Unauthorized          Code = 4010001
	Forbidden             Code = 4030001
	NotFound              Code = 4040001
	LimitConfigNotFound   Code = 4040002
	TransactionNotFound   Code = 4040003
	WorkflowNotFound      Code = 4040004
	SessionNotFound       Code = 4040005
	MethodNotAllowed      Code = 4050001
	ResourceLocked        Code = 4090001
	SessionStepInProgress Code = 4090002
	TooManyRequests       Code = 4290001

	// 5xx
	InternalServerError                Code = 5000001
	WorkflowDefinitionSerializeFailed  Code = 5000002
	WorkflowDefinitionDeserializeFaile Code = 5000003
	WorkflowParallelJoinConfigInvalid  Code = 5000004
	WorkflowNoMatchingEdge             Code = 5000005
	WorkflowNoViableFallback           Code = 5000006
	RequestAttrTypeMismatch            Code = 5000007
	ObjectStorageUploadFailed          Code = 5000008
	ExternalServiceError               Code = 5020001
	HTTPConnectionError                Code = 5030001
)

// HTTPStatus derives the HTTP status from the first 3 digits of the code.
func (c Code) HTTPStatus() int {
	status := int(c) / 10000
	if http.StatusText(status) == "" {
		return http.StatusBadRequest
	}
	return status
}
